//! Antigravity's status check, as the reference's `checkAntigravityProvider`
//! with the driver's health probe. The installation check avoids starting the runtime (a
//! PyInstaller bundle that unpacks about 1 GB per launch): it checks the
//! sign-in settings and resolves the installed runtime from disk
//! (`AntigravityInstallation.resolve`), a custom executable, the managed
//! install under `<home>/tools/antigravity-acp/<platform>-<arch>`, or
//! the managed Antigravity CLI or `agy` on PATH.
mod usage;
use super::{maintenance, now_iso, Draft, ProcessEnv};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

const RECORD_MAX_BYTES: u64 = 8 * 1024;
const SIGN_IN_MESSAGE: &str = "Sign in with Google to use Antigravity.";
const AUTH_UNCHECKED_MESSAGE: &str =
    "Antigravity is installed. Google account access is not checked yet.";

/// The instance's sign-in settings (`AntigravityAuthConfig`).
pub(crate) struct Auth {
    pub(crate) method: String,
    pub(crate) api_key: String,
    pub(crate) gcp_project: String,
    pub(crate) gcp_location: String,
}

impl Auth {
    pub(crate) fn of(config: &Value) -> Self {
        let text = |key: &str| config[key].as_str().unwrap_or("").to_owned();
        Self {
            method: config["authMethod"]
                .as_str()
                .unwrap_or("oauth-personal")
                .to_owned(),
            // `settingsSecretLiteral`: a referenced secret is not a key.
            api_key: text("apiKey"),
            gcp_project: text("gcpProject"),
            gcp_location: text("gcpLocation"),
        }
    }

    /// `antigravityAuthLabel`.
    pub(crate) fn label(&self) -> &'static str {
        match self.method.as_str() {
            "oauth-business" => "Gemini Enterprise",
            "gemini-api-key" => "Gemini API key",
            "agent-platform" => "Agent Platform",
            _ => "Google account",
        }
    }

    /// `antigravityAuthConfigIssue`.
    pub(crate) fn config_issue(&self) -> Option<&'static str> {
        let gcp = !self.gcp_project.is_empty() && !self.gcp_location.is_empty();
        match self.method.as_str() {
            "oauth-business" if !gcp => Some(
                "Gemini Enterprise needs a Google Cloud project and region in the Antigravity provider settings.",
            ),
            "gemini-api-key" if self.api_key.is_empty() => {
                Some("Enter a Gemini API key in the Antigravity provider settings.")
            }
            "agent-platform" if self.api_key.is_empty() && !gcp => Some(
                "Agent Platform needs an API key, or a GCP project and location, in the Antigravity provider settings.",
            ),
            _ => None,
        }
    }

    pub(crate) fn uses_credentials(&self) -> bool {
        matches!(self.method.as_str(), "gemini-api-key" | "agent-platform")
    }

    /// `antigravityAuthUsesBrowser`: browser sign-in for Google account and
    /// Gemini Enterprise, credential checks for API key and Agent Platform.
    pub(crate) fn uses_browser(&self) -> bool {
        !self.uses_credentials()
    }
}

/// Node's `process.platform` and `process.arch`.
fn target() -> (&'static str, &'static str) {
    let platform = match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        other => other,
    };
    let arch = match std::env::consts::ARCH {
        "x86_64" => "x64",
        "aarch64" => "arm64",
        other => other,
    };
    (platform, arch)
}

/// A resolved runtime (`AntigravityExecutable`): what to run and its
/// version, when known before it answers `initialize`.
pub(super) struct Executable {
    pub(super) version: Option<String>,
    pub(super) path: PathBuf,
}

fn is_executable_file(path: &Path, bytes: Option<u64>) -> bool {
    std::fs::metadata(path)
        .is_ok_and(|m| m.is_file() && bytes.is_none_or(|b| m.len() == b) && has_execute_bit(&m))
}

#[cfg(unix)]
fn has_execute_bit(metadata: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    metadata.permissions().mode() & 0o111 != 0
}

#[cfg(not(unix))]
fn has_execute_bit(_metadata: &std::fs::Metadata) -> bool {
    true
}

fn read_record(path: &Path) -> Result<Value, String> {
    let invalid = || "The managed runtime record is invalid. Reinstall Antigravity.".to_owned();
    let meta = std::fs::metadata(path).map_err(|_| read_failure())?;
    if !meta.is_file() || meta.len() > RECORD_MAX_BYTES {
        return Err(invalid());
    }
    let text = std::fs::read_to_string(path).map_err(|_| read_failure())?;
    serde_json::from_str(&text).map_err(|_| read_failure())
}

fn read_failure() -> String {
    "Could not read the Antigravity installation. Reinstall it or set a custom executable path."
        .into()
}

fn release_id(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|id| id.len() == 64 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
}

/// `completedRelease`: the managed release `release`, complete on disk.
fn completed_release(versions: &Path, release: &str) -> Result<Executable, String> {
    let directory = versions.join(release);
    let record = read_record(&directory.join(".install-complete.json"))?;
    let incomplete = || "The managed Antigravity runtime is incomplete. Reinstall it.".to_owned();
    let valid_shape = release_id(&record["releaseId"]).is_some()
        && record["version"].is_string()
        && record["executable"]["name"].is_string()
        && record["executable"]["bytes"].is_number()
        && (record["harness"].is_null()
            || (record["harness"]["name"].is_string() && record["harness"]["bytes"].is_number()));
    if !valid_shape {
        return Err(read_failure());
    }
    let windows = target().0 == "win32";
    let cli = if windows { "agy.exe" } else { "antigravity" };
    // Releases before the Antigravity CLI (an ACP server with a harness)
    // no longer run (#38970).
    if record["releaseId"] == release && record["executable"]["name"] != cli {
        return Err(format!(
            "Antigravity {} predates the Antigravity CLI and no longer works with this T3 Code release. Update it in Antigravity setup.",
            record["version"].as_str().unwrap_or("")
        ));
    }
    let bytes = |v: &Value| {
        v.as_f64()
            .filter(|b| b.fract() == 0.0 && *b > 0.0 && *b <= 9_007_199_254_740_991.0)
            .map(|b| b as u64)
    };
    let executable_bytes = bytes(&record["executable"]["bytes"]);
    if record["releaseId"] != release
        || executable_bytes.is_none()
        || record["version"].as_str().unwrap_or("").trim().is_empty()
        || !is_executable_file(&directory.join(cli), executable_bytes)
    {
        return Err(incomplete());
    }
    Ok(Executable {
        version: record["version"].as_str().map(str::to_owned),
        path: directory.join(cli),
    })
}

fn is_cli(candidates: &[&Path]) -> bool {
    let pattern = regex::Regex::new(r"(?i)^(?:agy|antigravity)(?:\.(?:exe|cmd|bat))?$").unwrap();
    candidates.iter().any(|c| {
        pattern.is_match(
            &c.file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default(),
        )
    })
}

/// `fromExternal`: a custom or PATH executable, if it can run.
fn from_external(candidate: &Path, versions: &Path) -> Result<Option<Executable>, String> {
    if !is_executable_file(candidate, None) {
        return Ok(None);
    }
    let real = std::fs::canonicalize(candidate).map_err(|_| read_failure())?;
    let directory = real.parent().map(Path::to_path_buf).unwrap_or_default();
    if let Ok(real_versions) = std::fs::canonicalize(versions) {
        let name = directory
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        if directory.parent() == Some(real_versions.as_path()) && release_id(&json!(name)).is_some()
        {
            return completed_release(&real_versions, &name).map(Some);
        }
    }
    // The candidate as found, not its real path, so version-manager shims work.
    // Only the agy CLI runs now; an ACP server with a harness does not (#38970).
    Ok(is_cli(&[candidate, &real]).then(|| Executable {
        version: None,
        path: candidate.to_path_buf(),
    }))
}

/// `commandCandidates`: a path as given, else each PATH entry's match.
fn candidates(command: &str, env: &ProcessEnv) -> Vec<PathBuf> {
    if command.contains('/') || command.contains('\\') {
        return maintenance::resolve_command_path(command, env)
            .map(|p| std::env::current_dir().unwrap_or_default().join(p))
            .into_iter()
            .collect();
    }
    env.get("PATH")
        .map(String::as_str)
        .unwrap_or("")
        .split(':')
        .filter(|entry| !entry.is_empty())
        .filter_map(|entry| {
            let mut single = env.clone();
            single.insert("PATH".into(), entry.to_owned());
            maintenance::resolve_command_path(command, &single)
                .map(|p| std::env::current_dir().unwrap_or_default().join(p))
        })
        .collect()
}

/// `AntigravityInstallation.parseAntigravityCliVersion`.
fn parse_cli_version(output: &str) -> Option<String> {
    regex::Regex::new(r"^(?:v|agy_acp_server_)?(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)$")
        .unwrap()
        .captures(output.trim())
        .map(|c| c[1].to_owned())
}

fn is_withdrawn(manifest: &Value, version: &str) -> bool {
    super::resolve_compatibility(&manifest["compatibility"], "antigravity", Some(version))
        .or_else(|| {
            super::resolve_compatibility(
                &crate::model_manifest::BUNDLED["compatibility"],
                "antigravity",
                Some(version),
            )
        })
        .is_some_and(|a| matches!(a["status"].as_str(), Some("broken" | "unsupported")))
}

fn serves_t3_code(version: &str) -> bool {
    crate::model_manifest::parse_semver(version)
        .is_none_or(|_| crate::model_manifest::compare_semver(version, "1.5.1").is_ge())
}

fn is_inside_managed_directory(managed: &Path, real_executable: &Path) -> bool {
    let root = std::fs::canonicalize(managed).unwrap_or_else(|_| managed.to_path_buf());
    real_executable.starts_with(&root)
}

async fn run_external_probe_command(
    executable: &Path,
    args: &[&str],
    env: &ProcessEnv,
) -> Option<String> {
    let mut spawn_env = env.clone();
    spawn_env.insert("AGY_CLI_DISABLE_AUTO_UPDATE".into(), "true".into());
    let cwd = std::env::current_dir().unwrap_or_default();
    let args: Vec<String> = args.iter().map(|a| (*a).to_owned()).collect();
    let output = super::run_collect(
        &executable.display().to_string(),
        &args,
        &spawn_env,
        &cwd,
        std::time::Duration::from_secs(5),
    )
    .await
    .ok()?;
    (output.code == 0).then_some(output.stdout)
}

/// `AntigravityInstallation.probeExternalVersion`.
async fn probe_external_version(executable: &Path, env: &ProcessEnv) -> Option<(String, bool)> {
    let stdout = run_external_probe_command(executable, &["--version"], env).await?;
    let version = parse_cli_version(&stdout)?;
    let supports_acp = run_external_probe_command(executable, &["acp", "--help"], env)
        .await
        .is_some();
    Some((version, supports_acp))
}

struct ResolvedForCheck {
    executable: Executable,
    path_compatible: bool,
}

fn resolve_managed(
    managed: &Path,
    versions: &Path,
    manifest: &Value,
) -> Result<Option<Executable>, String> {
    let active = managed.join("active.json");
    if !active.exists() {
        return Ok(None);
    }
    let record = read_record(&active)?;
    let release = release_id(&record["releaseId"]).ok_or_else(read_failure)?;
    let installed = completed_release(versions, release)?;
    let version = installed.version.clone().unwrap_or_default();
    if is_withdrawn(manifest, &version) {
        return Err(format!(
            "Antigravity {version} no longer works with this T3 Code release. Update it in Antigravity setup."
        ));
    }
    Ok(Some(installed))
}

/// `AntigravityInstallation.resolve` for status checks, probing PATH `agy`
/// binaries with `--version` and `acp --help` before falling back to managed.
async fn resolve_for_check(
    base: &Path,
    binary_path: &str,
    env: &ProcessEnv,
    manifest: &Value,
) -> Result<ResolvedForCheck, String> {
    let (platform, arch) = target();
    let managed = base
        .join("tools")
        .join("antigravity-acp")
        .join(format!("{platform}-{arch}"));
    let versions = managed.join("versions");
    let override_path = super::expand_home(binary_path.trim());
    if !override_path.is_empty() {
        for candidate in candidates(&override_path, env) {
            if let Some(selected) = from_external(&candidate, &versions)? {
                return Ok(ResolvedForCheck {
                    executable: selected,
                    path_compatible: false,
                });
            }
        }
        return Err(
            "The custom Antigravity executable is missing or not executable, or it is not the agy CLI."
                .into(),
        );
    }
    let mut incompatible: Option<Executable> = None;
    let mut unversioned: Option<Executable> = None;
    for candidate in candidates("agy", env) {
        if !is_executable_file(&candidate, None) {
            continue;
        }
        let Ok(real) = std::fs::canonicalize(&candidate) else {
            continue;
        };
        if is_inside_managed_directory(&managed, &real) || !is_cli(&[&candidate, &real]) {
            continue;
        }
        let Some((version, supports_acp)) = probe_external_version(&candidate, env).await else {
            unversioned.get_or_insert(Executable {
                version: None,
                path: candidate,
            });
            continue;
        };
        let compatible = !is_withdrawn(manifest, &version) && serves_t3_code(&version);
        if supports_acp && compatible {
            return Ok(ResolvedForCheck {
                executable: Executable {
                    version: Some(version),
                    path: candidate,
                },
                path_compatible: true,
            });
        }
        if supports_acp || !compatible {
            incompatible.get_or_insert(Executable {
                version: Some(version),
                path: candidate,
            });
        } else {
            unversioned.get_or_insert(Executable {
                version: None,
                path: candidate,
            });
        }
    }
    if let Some(installed) = resolve_managed(&managed, &versions, manifest)? {
        return Ok(ResolvedForCheck {
            executable: installed,
            path_compatible: false,
        });
    }
    if let Some(fallback) = incompatible.or(unversioned) {
        return Ok(ResolvedForCheck {
            executable: fallback,
            path_compatible: false,
        });
    }
    let supported =
        matches!(platform, "darwin" | "linux" | "win32") && matches!(arch, "x64" | "arm64");
    Err(if supported {
        "Antigravity ACP runtime is not installed. Install it in this environment's provider settings or set a custom ACP executable path. The Antigravity app, IDE, and CLI are separate installations.".into()
    } else {
        format!("Google does not publish an Antigravity runtime for {platform}-{arch}. Use a supported environment or a custom executable.")
    })
}

/// `AntigravityInstallation.resolve`.
pub(super) async fn resolve_executable(
    base: &Path,
    binary_path: &str,
    env: &ProcessEnv,
    manifest: &Value,
) -> Result<Executable, String> {
    resolve_for_check(base, binary_path, env, manifest)
        .await
        .map(|resolved| resolved.executable)
}

/// `resolveAntigravityInstanceDirectories(...).profile`.
fn profile_directory(state_dir: &Path, instance_id: &str) -> PathBuf {
    state_dir
        .join("providers")
        .join("antigravity")
        .join(hex::encode(Sha256::digest(instance_id.as_bytes())))
}

/// `isAntigravityTextGenerationAvailable`: no global hooks or MCP servers
/// in the profile that could act before a helper denies a tool.
pub(super) fn text_generation_available(profile: &Path) -> bool {
    for name in ["hooks.json", "mcp_config.json"] {
        let path = profile.join("config").join(name);
        if !path.exists() {
            continue;
        }
        let Ok(meta) = std::fs::metadata(&path) else {
            return false;
        };
        if !meta.is_file() || meta.len() > 64_000 {
            return false;
        }
        let empty = std::fs::read_to_string(&path).ok().is_some_and(|text| {
            if text.trim().is_empty() {
                return true;
            }
            let Ok(Value::Object(configuration)) = serde_json::from_str::<Value>(&text) else {
                return false;
            };
            let key = if name == "hooks.json" {
                "hooks"
            } else {
                "mcpServers"
            };
            match configuration.get(key) {
                Some(Value::Object(inner)) => inner.is_empty(),
                Some(_) => false,
                None => configuration.is_empty(),
            }
        });
        if !empty {
            return false;
        }
    }
    true
}

// ---------------------------------------------------------------------------
// Models

/// `ANTIGRAVITY_DEFAULT_MODEL`: the alias of the session's current model.
const DEFAULT_MODEL_ALIAS: &str = "antigravity-default";
/// `RUNTIME_MODES_WITHOUT_AUTO`.
const RUNTIME_MODES_WITHOUT_AUTO: [&str; 3] =
    ["approval-required", "auto-accept-edits", "full-access"];
const MAX_OPTION_CHOICES: usize = 64;
const MAX_TEXT_LENGTH: usize = 256;
const MAX_DESCRIPTION_LENGTH: usize = 1_024;

type ThinkingLevels = std::collections::HashMap<String, Option<Value>>;

/// What Antigravity sessions told the provider (the reference provider's
/// own draft, which its health checks update rather than replace): the
/// account a session started under, or a sign-in a session asked for.
#[derive(Clone, Debug, Default)]
pub(super) struct Session {
    /// The instance's settings when a session reported.
    pub(super) fingerprint: Value,
    /// A session started (`onSessionStarted`); false once one asked to sign
    /// in (`onAuthRequired`).
    pub(super) signed_in: bool,
    /// `initialize`'s `agentInfo.version`.
    pub(super) version: Option<String>,
    /// `buildAntigravityModelsFromSession`'s models.
    pub(super) models: Vec<Value>,
    /// `antigravityRuntimeModes`.
    pub(super) runtime_modes: Vec<&'static str>,
    /// The thinking options each model reported when selected; `None`
    /// means it has none.
    pub(super) thinking_levels: ThinkingLevels,
    pub(super) default_model: Option<String>,
}

impl Session {
    /// `onSessionStarted`: the session's account, version, runtime modes and
    /// models.
    pub(super) fn started(&mut self, initialized: &Value, setup: &Value, resumed: bool) {
        let options = setup["configOptions"].as_array().map(Vec::as_slice);
        if !resumed {
            if let Some(slug) = selected_model(setup, options).filter(|v| !v.is_empty()) {
                self.default_model = Some(slug.to_owned());
            }
        }
        observe_thinking_levels(&mut self.thinking_levels, options, !resumed);
        self.signed_in = true;
        if let Some(version) = initialized["agentInfo"]["version"]
            .as_str()
            .filter(|v| !v.is_empty())
        {
            self.version = Some(version.to_owned());
        }
        self.runtime_modes = runtime_modes(setup);
        self.models = build_models(
            setup,
            &self.thinking_levels,
            self.default_model.as_deref(),
            !resumed,
        );
    }

    /// `onConfigOptionsUpdated`: the models as the session's new options
    /// list them, for a signed-in account.
    pub(super) fn config_options_updated(&mut self, options: &[Value]) {
        observe_thinking_levels(&mut self.thinking_levels, Some(options), true);
        if self.signed_in {
            self.models = build_models(
                &json!({ "configOptions": options }),
                &self.thinking_levels,
                self.default_model.as_deref(),
                true,
            );
        }
    }

    /// `onAuthRequired` (`clearAccountMetadata`): signed out, without models.
    pub(super) fn sign_in_required(&mut self) {
        self.signed_in = false;
        self.models.clear();
        self.runtime_modes = RUNTIME_MODES_WITHOUT_AUTO.to_vec();
        self.thinking_levels.clear();
        self.default_model = None;
    }
}

/// `antigravityThinkingConfig`: the session's thinking level option.
fn thinking_config(options: Option<&[Value]>) -> Option<&Value> {
    options?
        .iter()
        .find(|option| option["category"] == "thought_level")
        .filter(|option| option["type"] == "select")
}

/// The session's model option (`id` or `category` "model").
fn model_config(options: Option<&[Value]>) -> Option<&Value> {
    options?
        .iter()
        .find(|option| option["id"] == "model" || option["category"] == "model")
}

/// A select option's choices, groups flattened (`flattenSelectChoices`).
pub(super) fn flatten_choices(option: &Value) -> Vec<&Value> {
    option["options"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|entry| match entry.get("value") {
            Some(_) => vec![entry],
            None => entry["options"].as_array().into_iter().flatten().collect(),
        })
        .collect()
}

/// `observeThinkingLevels`: the selected model's thinking options.
fn observe_thinking_levels(
    levels: &mut ThinkingLevels,
    options: Option<&[Value]>,
    authoritative: bool,
) {
    let Some(model) = model_config(options).filter(|m| m["type"] == "select") else {
        return;
    };
    if let Some(current) = model["currentValue"].as_str().filter(|c| !c.is_empty()) {
        let next = thinking_config(options);
        if authoritative {
            levels.insert(current.to_owned(), next.cloned());
        } else if let Some(known) = levels.get_mut(current) {
            match (known.as_ref(), next) {
                (_, None) => *known = None,
                (Some(old), Some(new))
                    if flatten_choices(new)
                        .iter()
                        .any(|v| v["value"] == old["currentValue"]) =>
                {
                    let mut merged = new.clone();
                    merged["currentValue"] = old["currentValue"].clone();
                    *known = Some(merged);
                }
                _ => {}
            }
        }
    }
}

/// `boundedText`: trimmed and cut to `maximum` characters.
fn bounded_text(value: &Value, maximum: usize) -> String {
    value
        .as_str()
        .unwrap_or("")
        .trim()
        .chars()
        .take(maximum)
        .collect()
}

/// `boundedOpaqueValue`.
fn bounded_opaque(value: &str, maximum: usize) -> Option<String> {
    (!value.is_empty() && value == value.trim() && value.encode_utf16().count() <= maximum)
        .then(|| value.to_owned())
}

/// `choiceId`.
fn choice_id(value: &str) -> Option<String> {
    if value.is_empty() {
        Some("_t3/empty".into())
    } else {
        bounded_opaque(value, MAX_TEXT_LENGTH)
    }
}

/// `acpProviderOptionDescriptors` of the thinking level option alone: its
/// select descriptor, if it has choices.
fn thinking_descriptor(option: &Value) -> Option<Value> {
    if matches!(
        option["category"].as_str(),
        Some("model" | "collaboration_mode")
    ) || option["type"] == "boolean"
    {
        return None;
    }
    let id = bounded_opaque(option["id"].as_str()?, MAX_TEXT_LENGTH)?;
    let mut seen = std::collections::HashSet::new();
    let mut choices = Vec::new();
    for candidate in flatten_choices(option) {
        let Some(choice) = candidate["value"].as_str().and_then(choice_id) else {
            continue;
        };
        if !seen.insert(choice.clone()) {
            continue;
        }
        let label = bounded_text(&candidate["name"], MAX_TEXT_LENGTH);
        let mut entry = serde_json::Map::new();
        entry.insert("id".into(), json!(choice));
        entry.insert(
            "label".into(),
            json!(if label.is_empty() {
                choice.clone()
            } else {
                label
            }),
        );
        let description = bounded_text(&candidate["description"], MAX_DESCRIPTION_LENGTH);
        if !description.is_empty() {
            entry.insert("description".into(), json!(description));
        }
        choices.push(Value::Object(entry));
        if choices.len() == MAX_OPTION_CHOICES {
            break;
        }
    }
    if choices.is_empty() {
        return None;
    }
    let mut descriptor = serde_json::Map::new();
    let label = bounded_text(&option["name"], MAX_TEXT_LENGTH);
    descriptor.insert("id".into(), json!(id));
    descriptor.insert(
        "label".into(),
        json!(if label.is_empty() { id.clone() } else { label }),
    );
    let description = bounded_text(&option["description"], MAX_DESCRIPTION_LENGTH);
    if !description.is_empty() {
        descriptor.insert("description".into(), json!(description));
    }
    descriptor.insert("type".into(), json!("select"));
    let current = option["currentValue"].as_str().and_then(choice_id);
    let listed = current
        .as_ref()
        .is_some_and(|current| choices.iter().any(|c| c["id"] == current.as_str()));
    descriptor.insert("options".into(), Value::Array(choices));
    if listed {
        descriptor.insert("currentValue".into(), json!(current));
    }
    descriptor.insert("role".into(), json!("reasoning"));
    Some(Value::Object(descriptor))
}

fn selected_model<'a>(setup: &'a Value, options: Option<&'a [Value]>) -> Option<&'a str> {
    match model_config(options).filter(|c| c["type"] == "select") {
        Some(config) => config["currentValue"].as_str(),
        None => setup["models"]["currentModelId"].as_str(),
    }
}

/// `buildAntigravityModelsFromSession`: the session's models (its `model`
/// option, else `models.availableModels`), each once, a later model of the
/// same name labelled with its id, with its thinking levels.
fn build_models(
    setup: &Value,
    thinking_levels: &ThinkingLevels,
    default_model: Option<&str>,
    authoritative: bool,
) -> Vec<Value> {
    let options = setup["configOptions"].as_array().map(Vec::as_slice);
    let config = model_config(options);
    let select = config.filter(|c| c["type"] == "select");
    let current = selected_model(setup, options);
    let entries: Vec<(String, String)> = match (config, select) {
        (_, Some(select)) => flatten_choices(select)
            .into_iter()
            .filter_map(|entry| {
                Some((
                    entry["value"].as_str()?.to_owned(),
                    entry["name"].as_str().unwrap_or("").to_owned(),
                ))
            })
            .collect(),
        (None, None) => setup["models"]["availableModels"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|model| {
                Some((
                    model["modelId"].as_str()?.to_owned(),
                    model["name"].as_str().unwrap_or("").to_owned(),
                ))
            })
            .collect(),
        (Some(_), None) => Vec::new(),
    };
    let default_model = match default_model {
        Some(slug) if entries.iter().any(|(value, _)| value == slug) => Some(slug),
        Some(_) => current,
        None if authoritative => current,
        None => None,
    };
    let mut seen = std::collections::HashSet::new();
    let mut names = std::collections::HashSet::new();
    let mut models = Vec::new();
    for (value, name) in entries {
        if value.trim().is_empty() || !seen.insert(value.clone()) {
            continue;
        }
        let base_name = if name.trim().is_empty() {
            value.clone()
        } else {
            name
        };
        let label = if names.contains(&base_name) {
            format!("{base_name} ({value})")
        } else {
            base_name.clone()
        };
        names.insert(base_name);
        let observed = if authoritative && Some(value.as_str()) == current {
            thinking_config(options)
        } else {
            thinking_levels.get(&value).and_then(Option::as_ref)
        };
        let mut model = serde_json::Map::new();
        model.insert("slug".into(), json!(value));
        model.insert("name".into(), json!(label));
        model.insert("isCustom".into(), json!(false));
        if Some(value.as_str()) == default_model {
            model.insert("isDefault".into(), json!(true));
            model.insert("aliases".into(), json!([DEFAULT_MODEL_ALIAS]));
        }
        model.insert(
            "capabilities".into(),
            json!({"optionDescriptors": observed.and_then(thinking_descriptor).into_iter().collect::<Vec<_>>() }),
        );
        models.push(Value::Object(model));
    }
    models
}

/// `antigravityRuntimeModes` (with `parseSessionModeState`): Auto only where
/// the session offers agy's own.
fn runtime_modes(setup: &Value) -> Vec<&'static str> {
    let mode_config = setup["configOptions"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|o| o["category"] == "mode" && o["type"] == "select");
    let pairs = |modes: Vec<&Value>, id: &str| -> Vec<(String, String)> {
        modes
            .into_iter()
            .map(|m| {
                (
                    m[id].as_str().unwrap_or("").trim().to_owned(),
                    m["name"].as_str().unwrap_or("").trim().to_owned(),
                )
            })
            .collect()
    };
    let (current, available) = if !setup["modes"].is_null() {
        (
            setup["modes"]["currentModeId"].as_str(),
            pairs(
                setup["modes"]["availableModes"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .collect(),
                "id",
            ),
        )
    } else if let Some(config) = mode_config {
        (
            config["currentValue"].as_str(),
            pairs(flatten_choices(config), "value"),
        )
    } else {
        (None, Vec::new())
    };
    let offers_auto = current.is_some_and(|c| !c.trim().is_empty())
        && available
            .iter()
            .any(|(id, name)| id == "auto" && !name.is_empty());
    if offers_auto {
        vec![
            "approval-required",
            "auto-accept-edits",
            "auto",
            "full-access",
        ]
    } else {
        RUNTIME_MODES_WITHOUT_AUTO.to_vec()
    }
}

/// `applyModelCatalog` with the manifest's Antigravity catalog: legacy
/// flags, and the catalog's default chat model as the default.
fn apply_catalog(models: &mut [Value], manifest: &Value) {
    let catalog = if manifest["providers"]["antigravity"].is_object() {
        &manifest["providers"]["antigravity"]
    } else {
        &crate::model_manifest::BUNDLED["providers"]["antigravity"]
    };
    let entries = catalog["models"].as_array().cloned().unwrap_or_default();
    for model in models.iter_mut() {
        if model["isCustom"] == true {
            continue;
        }
        let legacy = entries
            .iter()
            .find(|e| e["slug"] == model["slug"])
            .is_some_and(|e| e["status"] == "legacy");
        if legacy {
            model["isLegacy"] = json!(true);
        } else if let Some(object) = model.as_object_mut() {
            object.shift_remove("isLegacy");
        }
    }
    let Some(requested) = catalog["defaults"]["chat"].as_str() else {
        return;
    };
    if !models.iter().any(|m| m["slug"] == requested) {
        return;
    }
    let Some(previous) = models
        .iter()
        .position(|m| m["isDefault"] == true && m["slug"] != requested)
    else {
        return;
    };
    let moved: Vec<Value> = models[previous]["aliases"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    if let Some(object) = models[previous].as_object_mut() {
        object.shift_remove("isDefault");
        object.shift_remove("aliases");
    }
    if let Some(model) = models.iter_mut().find(|m| m["slug"] == requested) {
        let mut aliases: Vec<Value> = model["aliases"].as_array().cloned().unwrap_or_default();
        for alias in moved {
            if !aliases.contains(&alias) {
                aliases.push(alias);
            }
        }
        model["isDefault"] = json!(true);
        if !aliases.is_empty() {
            model["aliases"] = Value::Array(aliases);
        }
    }
}

// ---------------------------------------------------------------------------
// Check

/// `checkAntigravityProvider`: the installation probe applied to what
/// sessions reported (`session`), as the reference's `applyCheck` updates
/// its provider's draft.
#[allow(clippy::too_many_arguments)]
pub(super) async fn check(
    config: &Value,
    env: &ProcessEnv,
    instance_id: &str,
    base: &Path,
    state_dir: &Path,
    manifest: &Value,
    session: Option<&Session>,
    usage_access: bool,
) -> Draft {
    let auth = Auth::of(config);
    let checked_at = now_iso();
    let profile = profile_directory(state_dir, instance_id);
    let binary_path = config["binaryPath"].as_str().unwrap_or("");
    let (platform, arch) = target();
    let supported =
        matches!(platform, "darwin" | "linux" | "win32") && matches!(arch, "x64" | "arm64");
    let probe = match auth.config_issue() {
        Some(issue) => Err((issue.to_owned(), false)),
        None => resolve_for_check(base, binary_path, env, manifest)
            .await
            .map_err(|detail| {
                let missing =
                    regex::Regex::new(r"(?i)not installed|missing|incomplete|does not publish")
                        .unwrap()
                        .is_match(&detail);
                (detail, missing)
            }),
    };
    let base_auth = json!({"status": "unknown", "type": auth.method});
    let unchecked = if auth.uses_credentials() {
        format!(
            "Antigravity is installed. Connect with {} to load models.",
            auth.label()
        )
    } else {
        AUTH_UNCHECKED_MESSAGE.to_owned()
    };
    let account = session.map(|session| {
        let auth_value = if session.signed_in {
            json!({"status": "authenticated", "type": auth.method, "label": auth.label()})
        } else if auth.uses_credentials() {
            json!({"status": "unauthenticated", "type": auth.method, "label": auth.label()})
        } else {
            json!({"status": "unauthenticated"})
        };
        let mut models = session.models.clone();
        apply_catalog(&mut models, manifest);
        (session, auth_value, models)
    });
    let sign_in_message = if auth.uses_credentials() {
        format!(
            "Connect with {} to use Antigravity and load models.",
            auth.label()
        )
    } else {
        SIGN_IN_MESSAGE.to_owned()
    };
    let setup = |path_compatible: bool| {
        let can_install = supported && binary_path.trim().is_empty() && !path_compatible;
        json!({"canAuthenticate": true, "canInstall": can_install})
    };
    match probe {
        Err((detail, missing)) => {
            let message = if detail.trim().is_empty() {
                "Antigravity could not complete its local health check.".to_owned()
            } else {
                detail.trim().to_owned()
            };
            let mut extra = vec![
                ("setup", setup(false)),
                ("supportsTextGeneration", json!(false)),
                ("workspaceSnapshots", json!([])),
            ];
            let (auth_value, version, models) = match account {
                Some((session, auth_value, models)) => {
                    extra.push(("supportedRuntimeModes", json!(session.runtime_modes)));
                    let models = if missing || !session.signed_in {
                        Vec::new()
                    } else {
                        models
                    };
                    (auth_value, session.version.clone(), models)
                }
                None => (base_auth, None, Vec::new()),
            };
            Draft {
                installed: !missing,
                version,
                status: "error",
                auth: auth_value,
                checked_at,
                message: Some(message),
                models,
                usage_limits: Some(Value::Null),
                extra,
                ..Default::default()
            }
        }
        Ok(ResolvedForCheck {
            executable,
            path_compatible,
        }) => {
            let supports_text = text_generation_available(&profile);
            // Session metadata is memory-only. After a restart the profile can
            // still have a valid login before the first model refresh.
            let usage = if session.is_some_and(|s| !s.signed_in) {
                Value::Null
            } else if !matches!(auth.method.as_str(), "oauth-personal" | "oauth-business") {
                super::unavailable_usage(&checked_at, "unsupported", None)
            } else if !usage_access {
                super::needs_usage_access(&checked_at)
            } else {
                usage::read(&executable.path, &profile, env, &checked_at).await
            };
            let Some((session, auth_value, models)) = account else {
                return Draft {
                    installed: true,
                    version: executable.version,
                    status: "warning",
                    auth: base_auth,
                    checked_at,
                    message: Some(unchecked),
                    usage_limits: Some(usage),
                    extra: vec![
                        ("setup", setup(path_compatible)),
                        ("supportsTextGeneration", json!(supports_text)),
                        ("workspaceSnapshots", json!([])),
                    ],
                    ..Default::default()
                };
            };
            // A runtime found on PATH has no version until a session's
            // `initialize` names it.
            let version = executable.version.or_else(|| session.version.clone());
            Draft {
                installed: true,
                version,
                status: if session.signed_in {
                    "ready"
                } else {
                    "warning"
                },
                auth: auth_value,
                checked_at,
                message: (!session.signed_in).then_some(sign_in_message),
                models: if session.signed_in {
                    models
                } else {
                    Vec::new()
                },
                usage_limits: Some(usage),
                extra: vec![
                    ("setup", setup(path_compatible)),
                    (
                        "supportsTextGeneration",
                        json!(supports_text && session.signed_in),
                    ),
                    ("workspaceSnapshots", json!([])),
                    ("supportedRuntimeModes", json!(session.runtime_modes)),
                ],
                ..Default::default()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_config_issues_like_the_reference() {
        let auth = Auth::of(&json!({"authMethod": "agent-platform", "gcpProject": "p"}));
        assert!(auth
            .config_issue()
            .unwrap()
            .starts_with("Agent Platform needs"));
        let auth = Auth::of(&json!({"authMethod": "agent-platform", "apiKey": "k"}));
        assert!(auth.config_issue().is_none());
    }

    fn model_config_with(current: &str, options: Value) -> Value {
        json!({"id": "model", "name": "Model", "category": "model", "type": "select",
            "currentValue": current, "options": options})
    }

    #[test]
    fn legacy_session_models_count_only_without_a_model_option() {
        let options = json!([{"value": "a", "name": "A"}, {"value": "b", "name": "B"}]);
        let legacy = json!({"models": {"currentModelId": "a", "availableModels": [
            {"modelId": "a", "name": "A"}, {"modelId": "b", "name": "B"}]}});
        let with_option =
            json!({"models": legacy["models"], "configOptions": [model_config_with("a", options)]});
        let none = ThinkingLevels::new();
        assert_eq!(
            build_models(&legacy, &none, None, true),
            build_models(&with_option, &none, None, true)
        );
        assert_eq!(
            build_models(&legacy, &none, None, true)[0],
            json!({"slug": "a", "name": "A", "isCustom": false,
            "isDefault": true, "aliases": ["antigravity-default"], "capabilities": {"optionDescriptors": []}})
        );
        let empty = json!({"models": legacy["models"], "configOptions": [model_config_with("a", json!([]))]});
        assert!(build_models(&empty, &none, None, true).is_empty());
    }

    #[test]
    fn grouped_options_flatten_and_repeated_names_carry_their_ids() {
        let setup = json!({"configOptions": [model_config_with("pro", json!([
            {"group": "Flash", "name": "Flash", "options": [{"value": "f1", "name": "Flash"}, {"value": "f2", "name": "Flash"}]},
            {"group": "Pro", "name": "Pro", "options": [{"value": "pro", "name": "Pro"}, {"value": "f1", "name": "Flash"}]}]))]});
        let models = build_models(&setup, &ThinkingLevels::new(), None, true);
        let slugs: Vec<&str> = models.iter().map(|m| m["slug"].as_str().unwrap()).collect();
        assert_eq!(slugs, ["f1", "f2", "pro"]);
        assert_eq!(models[1]["name"], "Flash (f2)");
        assert_eq!(models[2]["isDefault"], true);
        assert!(models[0].get("isDefault").is_none());
    }

    #[test]
    fn each_model_offers_the_thinking_levels_it_reported() {
        let thinking = |current: &str| {
            json!({"id": "thinking_level", "name": "Thinking Level", "category": "thought_level",
                "type": "select", "currentValue": current,
                "options": [{"value": "low", "name": "Low"}, {"value": "high", "name": "High"}]})
        };
        let setup = json!({"configOptions": [model_config_with("gemini", json!([
            {"value": "gemini", "name": "Gemini"}, {"value": "claude", "name": "Claude"},
            {"value": "plain", "name": "Plain"}, {"value": "unseen", "name": "Unseen"}])), thinking("high")]});
        let mut levels = ThinkingLevels::new();
        levels.insert("claude".into(), Some(thinking("low")));
        levels.insert("plain".into(), None);
        let models = build_models(&setup, &levels, None, true);
        let of = |slug: &str| {
            models.iter().find(|m| m["slug"] == slug).unwrap()["capabilities"]["optionDescriptors"]
                [0]
            .clone()
        };
        assert_eq!(of("gemini")["currentValue"], "high");
        assert_eq!(of("gemini")["role"], "reasoning");
        assert_eq!(of("claude")["currentValue"], "low");
        assert!(of("plain").is_null());
        assert!(of("unseen").is_null());
    }

    #[test]
    fn auto_is_offered_only_where_the_session_lists_it() {
        let modes = |ids: &[&str]| {
            json!({"modes": {"currentModeId": "default",
            "availableModes": ids.iter().map(|id| json!({"id": id, "name": id})).collect::<Vec<_>>()}})
        };
        assert_eq!(runtime_modes(&modes(&["default", "auto"])).len(), 4);
        assert_eq!(
            runtime_modes(&modes(&["default"])),
            RUNTIME_MODES_WITHOUT_AUTO
        );
        assert_eq!(runtime_modes(&json!({})), RUNTIME_MODES_WITHOUT_AUTO);
    }
}

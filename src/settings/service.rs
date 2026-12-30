//! Reads and writes settings.json and its private sidecars as one transaction.
use super::*;
#[cfg(feature = "native")]
use crate::config::ServerPaths;
use crate::persistence::{DocumentStore, WriteMode};
use serde_json::{json, Value};
use std::{
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

pub struct Settings {
    settings_path: PathBuf,
    secrets_dir: PathBuf,
    history_dir: Option<PathBuf>,
    documents: Arc<dyn DocumentStore>,
    #[cfg(feature = "native")]
    pub(crate) resolver: secrets::Resolver,
    pub(crate) policy: policy::Policy,
    lock: Mutex<Option<LastWrite>>,
    defaults: Value,
    #[cfg(feature = "native")]
    pub(crate) cleanup_changed: tokio::sync::Notify,
    changes: tokio::sync::broadcast::Sender<(Value, Value)>,
}

struct LastWrite {
    settings: Value,
    /// Platform monotonic milliseconds at the write.
    at: u64,
    revision: Option<crate::persistence::Revision>,
}

struct Loaded {
    raw: Value,
    settings: Value,
    invalid: Option<String>,
}

fn parse_settings(raw: &Value, policy: &policy::Policy) -> Result<Value, String> {
    let mut input = policy.with_defaults(raw);
    if input["responseStreamingMode"] == "token" {
        input["responseStreamingMode"] = json!("paragraph");
    }
    if let Some(entries) = input
        .get_mut("projectSettingsOverrides")
        .and_then(Value::as_object_mut)
    {
        for p in entries.values_mut() {
            if p["responseStreamingMode"] == "token" {
                p["responseStreamingMode"] = json!("paragraph")
            }
        }
    }
    let canonical = schema::normalize(&input)?;
    for k in ["providers", "github", "bitbucket"] {
        if raw.get(k).is_some_and(|v| !v.is_object()) {
            return Err(format!("Expected object\n  at [\"{k}\"]"));
        }
    }
    Ok(canonical)
}
fn strip(current: &Value, default: Option<&Value>, built: &Value) -> Option<Value> {
    if default == Some(current) {
        return None;
    }
    if let (Some(fields), Some(defaults)) =
        (current.as_object(), default.and_then(Value::as_object))
    {
        let mut sparse = serde_json::Map::new();
        for (k, v) in fields {
            let d = defaults.get(k);
            let atomic = matches!(
                k.as_str(),
                "backgroundActivity"
                    | "automaticGitFetchInterval"
                    | "providerHealthRefreshInterval"
                    | "sourceControlWriterModelSelection"
                    | "reviewGuideModelSelection"
                    | "textGenerationModelSelection"
                    | "fallbackModelSelection"
                    | "pullRequestMergeMethod"
                    | "defaultThreadEnvMode"
            ) || built.get(k) == Some(&Value::Null);
            let value = if atomic {
                (Some(v) != d).then(|| v.clone())
            } else {
                strip(v, d, built)
            };
            if let Some(value) = value {
                sparse.insert(k.clone(), value);
            }
        }
        return (!sparse.is_empty()).then_some(sparse.into());
    }
    Some(current.clone())
}
// Reinserted explicit policy defaults must still encode in schema order.
fn sparse_order(sparse: Value, normalized: &Value) -> Value {
    match (sparse, normalized.as_object()) {
        (Value::Object(mut fields), Some(shape)) => Value::Object(
            shape
                .iter()
                .filter_map(|(key, v)| {
                    fields
                        .shift_remove(key)
                        .map(|s| (key.clone(), sparse_order(s, v)))
                })
                .collect(),
        ),
        (value, _) => value,
    }
}
impl Settings {
    #[cfg(feature = "native")]
    pub(crate) fn database_dir(&self) -> Option<&Path> {
        self.history_dir.as_deref()
    }

    /// The settings service over `documents`, which holds settings.json.
    #[cfg(feature = "native")]
    pub(crate) fn open_in(
        paths: &ServerPaths,
        documents: Arc<dyn DocumentStore>,
    ) -> anyhow::Result<Self> {
        let policy = policy::Policy::load(&*documents)?;
        Self::open(
            paths.settings.clone(),
            paths.secrets.clone(),
            // Only read for its statev2.sqlite.
            Some(paths.database_dir.clone()),
            documents,
            policy,
        )
    }

    pub(crate) fn open_plane(
        dir: &Path,
        documents: Arc<dyn DocumentStore>,
        managed_policy: Option<Value>,
    ) -> anyhow::Result<Self> {
        let policy = managed_policy
            .map(policy::Policy::parse)
            .transpose()?
            .unwrap_or_default();
        Self::open(
            dir.join("settings.json"),
            dir.join("secrets"),
            None,
            documents,
            policy,
        )
    }

    #[cfg(test)]
    pub(crate) fn open_with_test_locked_settings(
        dir: &Path,
        documents: Arc<dyn DocumentStore>,
        locked_keys: &[&str],
    ) -> anyhow::Result<Self> {
        Self::open(
            dir.join("settings.json"),
            dir.join("secrets"),
            None,
            documents,
            policy::Policy::with_test_locked_settings(locked_keys),
        )
    }

    fn open(
        settings_path: PathBuf,
        secrets_dir: PathBuf,
        history_dir: Option<PathBuf>,
        documents: Arc<dyn DocumentStore>,
        policy: policy::Policy,
    ) -> anyhow::Result<Self> {
        secrets::ensure_dir(&*documents, &secrets_dir)?;
        let defaults = schema::normalize(&policy.default_settings()).map_err(anyhow::Error::msg)?;
        let service = Self {
            #[cfg(feature = "native")]
            cleanup_changed: Default::default(),
            changes: tokio::sync::broadcast::channel(64).0,
            settings_path,
            secrets_dir,
            history_dir,
            documents,
            #[cfg(feature = "native")]
            resolver: Default::default(),
            policy,
            lock: Mutex::new(None),
            defaults,
        };
        service.load()?;
        Ok(service)
    }
    fn error(&self, operation: &str) -> Value {
        json!({"_tag":"ServerSettingsError","settingsPath":self.settings_path,"operation":operation})
    }
    fn io_failure(&self, err: &anyhow::Error, fallback: &str) -> Value {
        err.downcast_ref::<io::Error>()
            .and_then(|e| secrets::rpc_error(&self.settings_path, e))
            .unwrap_or_else(|| self.error(fallback))
    }
    fn save(&self, settings: &Value, raw: &Value) -> io::Result<()> {
        let normalized = schema::normalize_runtime(settings).map_err(io::Error::other)?;
        let stripped = strip(&normalized, Some(&self.defaults), &schema::defaults())
            .unwrap_or_else(|| json!({}));
        let disk = schema::encode_disk(sparse_order(
            self.policy.keep_stored(&stripped, &normalized, raw),
            &normalized,
        ));
        let mut bytes = Vec::new();
        crate::wire_json::pretty(&mut bytes, &disk)?;
        bytes.push(b'\n');
        self.documents
            .write(&self.settings_path, &bytes, WriteMode::ReplaceTarget)
    }
    /// Reads the MCP gateway / agent tools fields directly from raw `settings.json`
    /// without altering the schema-validated `internal()` / `client()` surface,
    /// materializing stored MCP server secrets from `secrets_dir`.
    pub(crate) fn mcp_tools_settings(&self) -> anyhow::Result<Value> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let raw = self.read_raw_settings()?;
        let effective = self
            .policy
            .summary()
            .map(|_| self.policy.effective(&self.policy.with_defaults(&raw)));
        let mut extracted = extract_mcp_tools_settings(effective.as_ref().unwrap_or(&raw));
        if self.mcp_startup_locked() {
            extracted["eagerMcpServersLocked"] = json!(true);
        }
        Ok(self.materialize_mcp_tools(&extracted))
    }

    fn mcp_startup_locked(&self) -> bool {
        self.policy.summary().is_some_and(|summary| {
            summary["lockedSettings"]
                .as_array()
                .is_some_and(|keys| keys.iter().any(|k| k == "eagerMcpServers"))
        })
    }
    /// Checks whether managed policy locks `mcpServers` / `projectSettingsOverrides`
    /// for `(project_id, name)` before callers execute side effects such as
    /// consuming one-time `secretRef`s or signing out leftover OAuth grants.
    pub(crate) fn check_mcp_server_writable(
        &self,
        project_id: Option<&str>,
        name: &str,
    ) -> Result<(), Value> {
        if let Some(summary) = self.policy.summary() {
            if let Some(locked_key) = locked_mcp_server_setting(summary, project_id, name) {
                let mut e = self.error("write-managed-setting");
                e["settingKey"] = json!(locked_key);
                e["cause"] = json!({
                    "name": "Error",
                    "message": format!("Setting \"{locked_key}\" is locked by managed policy."),
                });
                return Err(e);
            }
        }
        Ok(())
    }
    /// Adds, replaces (`Some(entry)`), or removes (`None`) an MCP server entry
    /// at the environment level (`project_id == None`) or project override level
    /// (`project_id == Some`), persisting redacted settings and private secret files.
    pub(crate) fn update_mcp_server(
        &self,
        project_id: Option<&str>,
        name: &str,
        entry: Option<&Value>,
    ) -> Result<Value, Value> {
        self.update_mcp_server_with_reconcile(project_id, name, entry, true)
    }

    /// `save_server_with` already runs its own before/after grant cleanup for
    /// the environment entry, so it opts out of the shared reconciliation.
    pub(crate) fn update_mcp_server_without_reconcile(
        &self,
        project_id: Option<&str>,
        name: &str,
        entry: Option<&Value>,
    ) -> Result<Value, Value> {
        self.update_mcp_server_with_reconcile(project_id, name, entry, false)
    }

    fn update_mcp_server_with_reconcile(
        &self,
        project_id: Option<&str>,
        name: &str,
        entry: Option<&Value>,
        reconcile_grants: bool,
    ) -> Result<Value, Value> {
        let mut guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        *guard = None;
        self.check_mcp_server_writable(project_id, name)?;
        if entry.is_some_and(|e| e.get("eager").is_some()) && self.mcp_startup_locked() {
            let mut error = self.error("write-managed-setting");
            error["settingKey"] = json!("eagerMcpServers");
            error["cause"] =
                json!({"message":"A policy sets which servers start with every session."});
            return Err(error);
        }
        let mut raw = self
            .read_raw_settings()
            .map_err(|e| self.io_failure(&e, "read-file"))?;
        if !raw.is_object() {
            raw = json!({});
        }
        let current_tools = extract_mcp_tools_settings(&raw);
        let before_tools = self.materialize_mcp_tools(&current_tools);
        let mut next_tools = current_tools.clone();
        if let Some(pid) = project_id {
            let projects = next_tools
                .as_object_mut()
                .expect("object")
                .entry("projectSettingsOverrides")
                .or_insert_with(|| json!({}));
            let proj = projects
                .as_object_mut()
                .expect("object")
                .entry(pid.to_owned())
                .or_insert_with(|| json!({}));
            let servers = proj
                .as_object_mut()
                .expect("object")
                .entry("mcpServers")
                .or_insert_with(|| json!({}));
            if let Some(map) = servers.as_object_mut() {
                match entry {
                    Some(v) => {
                        let saved = mutations::project_mcp_server(map.get(name), v);
                        map.insert(name.to_owned(), saved);
                    }
                    None => {
                        map.shift_remove(name);
                    }
                }
            }
        } else {
            // Global startup preferences are a set separate from the server
            // configs. Write both under this one settings transaction.
            if let Some(entry) = entry {
                let mut config = entry.clone();
                if let Some(eager) = config.as_object_mut().and_then(|o| o.shift_remove("eager")) {
                    mutations::set_membership(
                        &mut next_tools["eagerMcpServers"],
                        &json!(name),
                        eager == true,
                    );
                }
                next_tools["mcpServers"][name] = config;
            } else if let Some(map) = next_tools["mcpServers"].as_object_mut() {
                map.shift_remove(name);
            }
        }
        let (disk_tools, changes) =
            crate::mcp_gateway::plan_mcp_server_secrets(&current_tools, &next_tools);
        for change in &changes {
            match change {
                crate::mcp_gateway::McpSecretChange::Write { secret_name, value } => {
                    let path = self.secrets_dir.join(format!("{secret_name}.bin"));
                    self.documents
                        .write(&path, value.as_bytes(), WriteMode::Private)
                        .map_err(|e| self.io_failure(&e.into(), "write-secret"))?;
                }
                crate::mcp_gateway::McpSecretChange::Copy { secret_name, from } => {
                    let src = self.secrets_dir.join(format!("{from}.bin"));
                    let dst = self.secrets_dir.join(format!("{secret_name}.bin"));
                    if let Ok(bytes) = self.documents.read(&src) {
                        self.documents
                            .write(&dst, &bytes, WriteMode::Private)
                            .map_err(|e| self.io_failure(&e.into(), "write-secret"))?;
                    }
                }
                crate::mcp_gateway::McpSecretChange::Remove { .. } => {}
            }
        }
        apply_mcp_tools_to_raw(&mut raw, &disk_tools, project_id);
        let mut bytes = Vec::new();
        crate::wire_json::pretty(&mut bytes, &raw)
            .map_err(|e| self.io_failure(&e.into(), "write-file"))?;
        bytes.push(b'\n');
        self.documents
            .write(&self.settings_path, &bytes, WriteMode::ReplaceTarget)
            .map_err(|e| self.io_failure(&e.into(), "write-file"))?;
        for change in &changes {
            if let crate::mcp_gateway::McpSecretChange::Remove { secret_name } = change {
                let path = self.secrets_dir.join(format!("{secret_name}.bin"));
                let _ = self.documents.remove(&path);
            }
        }
        let after_tools = self.materialize_mcp_tools(&disk_tools);
        #[cfg(feature = "native")]
        if reconcile_grants {
            crate::mcp_gateway::cleanup_mcp_grants_after_settings_change(
                &self.documents,
                &self.secrets_dir,
                &before_tools,
                &after_tools,
            )
            .map_err(|detail| {
                let mut error = self.error("write-file");
                error["cause"] = json!({"name": "Error", "message": detail});
                error
            })?;
        }
        #[cfg(not(feature = "native"))]
        let _ = (reconcile_grants, &before_tools);
        drop(guard);
        if self.changes.receiver_count() > 0 {
            if let Ok(effective) = self.internal() {
                let _ = self.changes.send((
                    secrets::redact(&effective, false),
                    secrets::redact(&effective, true),
                ));
            }
        }
        Ok(after_tools)
    }
    fn read_raw_settings(&self) -> anyhow::Result<Value> {
        match self.documents.read(&self.settings_path) {
            Ok(bytes) => json_syntax::parse_file(&bytes).map_err(anyhow::Error::msg),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(json!({})),
            Err(e) => Err(e.into()),
        }
    }
    fn materialize_mcp_tools(&self, settings: &Value) -> Value {
        crate::mcp_gateway::materialize_mcp_server_secrets(settings, &|secret_name| {
            let path = self.secrets_dir.join(format!("{secret_name}.bin"));
            self.documents
                .read(&path)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
        })
    }
    fn load(&self) -> anyhow::Result<Loaded> {
        let input = match self.documents.read(&self.settings_path) {
            Ok(bytes) => json_syntax::parse_file(&bytes),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(json!({})),
            Err(e) => {
                let syscall = if e.kind() == io::ErrorKind::IsADirectory {
                    "read"
                } else {
                    "open"
                };
                return Err(failure::file(
                    e,
                    "read-file",
                    "readFile",
                    syscall,
                    &self.settings_path,
                )
                .into());
            }
        };
        let decoded = input.and_then(|raw| Ok((parse_settings(&raw, &self.policy)?, raw)));
        let (mut settings, raw) = match decoded {
            Ok(fields) => fields,
            Err(message) => {
                let mut safe = self.defaults.clone();
                safe["continueThreadsAfterServerUpdate"] = json!(false);
                safe["usageHistoryRetentionDays"] = json!("unlimited");
                safe["requireConnectDeviceApproval"] = json!(true);
                safe["enablePreviewTunnel"] = json!(false);
                safe["enableAgentBrowserAccess"] = json!(false);
                safe["defaultRuntimeMode"] = json!("approval-required");
                safe["providerDisplayNamesMigrated"] = json!(true);
                safe["sidebarAutoSettleAfterDays"] = Value::Null;
                safe["sidebarAutoSettleOnMerge"] = json!(false);
                safe["promptSuggestionsEnabled"] = json!(false);
                safe["deleteOldToolCalls"] = json!(false);
                safe["telemetryTier"] = json!("off");
                mutations::normalize(&mut safe);
                return Ok(Loaded {
                    raw: Value::Null,
                    settings: safe,
                    invalid: Some(message),
                });
            }
        };
        let was_folded = settings["projectSettingsFolded"].clone();
        let prior_hosts = settings["sourceControlHosts"].clone();
        mutations::migrate(&mut settings, &raw, self.history_dir.as_deref())?;
        let otherwise_changed =
            was_folded != settings["projectSettingsFolded"] || raw.get("providers").is_some();
        let settings = secrets::migrate(
            settings,
            prior_hosts,
            &raw,
            &*self.documents,
            &self.secrets_dir,
            otherwise_changed,
            |disk| self.save(disk, &raw),
        )?;
        Ok(Loaded {
            raw,
            settings,
            invalid: None,
        })
    }
    fn effective(&self, disk: &Value) -> anyhow::Result<Value> {
        let materialized = secrets::materialize(&*self.documents, disk, &self.secrets_dir)?;
        let mut value = self.policy.effective(&materialized);
        secrets::clear_moved_data_center_token(&materialized, &mut value);
        mutations::effective_selection(&mut value, |driver| {
            self.policy.provider_denial(driver).is_none()
        });
        schema::normalize_runtime(&value).map_err(anyhow::Error::msg)
    }
    /// The revisions of every document `internal` reads: the settings file
    /// and the secret files it may fill in. While they are unchanged,
    /// `internal` returns the same settings, so a poller can skip re-reading
    /// them.
    pub(crate) fn source_revisions(&self) -> Vec<(PathBuf, Option<crate::persistence::Revision>)> {
        let mut sources = vec![(
            self.settings_path.clone(),
            self.documents.revision(&self.settings_path),
        )];
        let mut secrets = self.documents.list(&self.secrets_dir).unwrap_or_default();
        secrets.sort();
        for path in secrets {
            let revision = self.documents.revision(&path);
            sources.push((path, revision));
        }
        sources
    }
    pub(crate) fn internal(&self) -> anyhow::Result<Value> {
        let settings = self.read_effective()?;
        #[cfg(feature = "native")]
        let settings = {
            use sha2::{Digest, Sha256};
            let mut settings = settings;
            if let Some(instances) = settings["providerInstances"].as_object_mut() {
                for (id, instance) in instances {
                    if instance["driver"] != "codex" || instance["config"]["setupMode"] != "managed"
                    {
                        continue;
                    }
                    // A new managed account must never inherit the user's CLI login.
                    // Resolve once for status, sign-in and turns without editing settings.json.
                    let config = &mut instance["config"];
                    let explicit = ["shadowHomePath", "homePath"].into_iter().find_map(|key| {
                        config[key]
                            .as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    });
                    let home = match explicit {
                        Some(path) => crate::provider_status::expand_home(path),
                        None => self
                            .settings_path
                            .with_file_name("providers")
                            .join("codex")
                            .join(hex::encode(Sha256::digest(id)))
                            .display()
                            .to_string(),
                    };
                    config["homePath"] = json!(home);
                    // Turns apply instance variables after their home. Keep them
                    // on the same account as the CLI login and status probes.
                    if let Some(vars) = instance
                        .get_mut("environment")
                        .and_then(Value::as_array_mut)
                    {
                        vars.retain(|var| {
                            !var["name"]
                                .as_str()
                                .is_some_and(|name| name.eq_ignore_ascii_case("CODEX_HOME"))
                        });
                    }
                }
            }
            settings
        };
        Ok(settings)
    }
    fn read_effective(&self) -> anyhow::Result<Value> {
        let mut guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        // The upstream watcher debounces a writer's own filesystem events for 100 ms.
        if let Some(written) = guard.as_ref() {
            if crate::platform::monotonic_ms().saturating_sub(written.at) < 100
                && written.revision == self.documents.revision(&self.settings_path)
            {
                return self.effective(&written.settings);
            }
        }
        *guard = None;
        self.effective(&self.load()?.settings)
    }
    pub(crate) fn client(&self, references: bool) -> Result<Value, Value> {
        self.read_effective()
            .map(|v| secrets::redact(&v, references))
            .map_err(|e| self.io_failure(&e, "read-file"))
    }
    #[cfg(feature = "native")]
    pub(crate) fn get_speech_key(&self, kind: &str) -> anyhow::Result<Value> {
        let settings = self.internal()?;
        let stored = &settings["cloudSpeechCredentials"][kind];
        if !stored.is_null() && stored != "" {
            return Ok(stored.clone());
        }
        if kind == "elevenlabs" {
            let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
            let ref_path = self.secrets_dir.join("voice-cloud-elevenlabs.ref.json");
            if let Some(bytes) = self.documents.read_optional(&ref_path)? {
                if let Ok(value) = serde_json::from_slice::<Value>(&bytes) {
                    if secrets::reference(&value) {
                        return Ok(value);
                    }
                }
            }
            let bin_path = self.secrets_dir.join("voice-cloud-elevenlabs.bin");
            if let Some(bytes) = self.documents.read_optional(&bin_path)? {
                let text = String::from_utf8_lossy(&bytes);
                let clean = text.strip_prefix('\u{feff}').unwrap_or(&text);
                if !clean.is_empty() {
                    return Ok(json!(clean));
                }
            }
            return Ok(Value::String(String::new()));
        }
        Ok(stored.clone())
    }
    #[cfg(feature = "native")]
    pub(crate) fn set_speech_key(&self, kind: &str, key: &Value) -> Result<Value, Value> {
        self.update(
            &json!({"patch":{"cloudSpeechCredentials":{kind:key}}}),
            true,
        )
    }
    pub(crate) fn subscribe(&self) -> tokio::sync::broadcast::Receiver<(Value, Value)> {
        self.changes.subscribe()
    }
    pub(crate) fn update(&self, payload: &Value, references: bool) -> Result<Value, Value> {
        self.update_with(references, |_| std::borrow::Cow::Borrowed(payload))
    }

    #[cfg(feature = "native")]
    pub(crate) fn save_project_defaults(&self, id: &str, input: &Value) -> Result<(), Value> {
        let create = input["type"] == "project.create";
        let delete = input["type"] == "project.delete";
        let fields = [
            ("scripts", "defaultProjectScripts"),
            ("defaultModelSelection", "defaultModelSelection"),
            ("defaultThreadEnvMode", "defaultThreadEnvMode"),
            ("autoPull", "defaultAutoPull"),
        ];
        if !delete
            && !fields
                .iter()
                .any(|(key, _)| (!create || *key == "scripts") && input.get(key).is_some())
        {
            return Ok(());
        }
        self.update_with(true, |settings| {
            let saved = &settings["projectSettingsOverrides"][id];
            let entry = if delete {
                saved.get("worktreeCleanup").map_or(Value::Null, |cleanup| {
                    json!({
                        "worktreeCleanup":cleanup, "providerInstances":{}
                    })
                })
            } else {
                let mut entry = saved.as_object().cloned().unwrap_or_default();
                for (key, field) in fields {
                    if create && key != "scripts" {
                        continue;
                    }
                    if let Some(value) = input.get(key) {
                        if value.is_null() {
                            entry.shift_remove(field);
                        } else {
                            entry.insert(field.into(), value.clone());
                        }
                    }
                }
                Value::Object(entry)
            };
            std::borrow::Cow::Owned(json!({"patch":{"projectSettingsOverrides":{id:entry}}}))
        })
        .map(|_| ())
    }

    fn update_with<'a>(
        &self,
        references: bool,
        make_payload: impl FnOnce(&Value) -> std::borrow::Cow<'a, Value>,
    ) -> Result<Value, Value> {
        let mut guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        *guard = None;
        let loaded = self.load().map_err(|e| self.io_failure(&e, "read-file"))?;
        if let Some(message) = loaded.invalid {
            let mut error = self.error("read-file");
            error["cause"] = json!({"name":"SchemaError","message":message});
            return Err(error);
        }
        let payload = make_payload(&loaded.settings);
        let payload = payload.as_ref();
        for operation in ["setProjectMcpServer", "removeProjectMcpServer"] {
            let change = &payload["patch"][operation];
            if let (Some(project), Some(name)) =
                (change["projectId"].as_str(), change["name"].as_str())
            {
                self.check_mcp_server_writable(Some(project), name)?;
            }
        }
        for (id, entry) in payload["patch"]["secretProviders"]
            .as_object()
            .into_iter()
            .flatten()
        {
            if entry.is_null() {
                continue;
            }
            let kind = entry["kind"].as_str().unwrap_or("");
            let problem = if kind != "one_password" {
                Some(format!("Unsupported secret provider kind: {kind}."))
            } else if !valid_account(&entry["config"]["account"]) {
                Some(format!("Invalid {kind} config for secret provider {id}."))
            } else {
                None
            };
            if let Some(message) = problem {
                let mut e = self.error("write-secret-provider");
                e["cause"] = json!({"name":"Error","message":message});
                return Err(e);
            }
        }
        let current = &loaded.settings;
        let next = mutations::apply(current, payload).map_err(|operation| {
            let mut e = self.error(&operation);
            if operation == "create-provider-instance" {
                e["providerInstanceId"] = payload["providerInstanceMutation"]["instanceId"].clone()
            }
            e
        })?;
        let next = secrets::restore_references(current, next);
        let mut next = schema::normalize_runtime(&next).map_err(|message| {
            json!({"_tag":"ServerSettingsError","settingsPath":"<memory>","operation":"normalize",
                   "cause":{"name":"SchemaError","message":message}})
        })?;
        mutations::normalize(&mut next);
        let next = self
            .policy
            .vet_write(current, &next, &payload["patch"])
            .map_err(|fields| {
                let mut e = self.error("write-managed-setting");
                if let Some(fields) = fields.as_object() {
                    e.as_object_mut().unwrap().extend(fields.clone());
                }
                e
            })?;
        let prepared = secrets::prepare(current, next);
        #[cfg(feature = "native")]
        let before_mcp_tools = self.materialize_mcp_tools(&extract_mcp_tools_settings(&loaded.raw));
        prepared
            .persist(&*self.documents, &self.secrets_dir, |disk| {
                self.save(disk, &loaded.raw)
            })
            .map_err(|e| self.io_failure(&e.into(), "write-file"))?;
        #[cfg(feature = "native")]
        {
            let after_mcp_tools =
                self.materialize_mcp_tools(&extract_mcp_tools_settings(&prepared.disk));
            if before_mcp_tools != after_mcp_tools {
                if let Err(error) = crate::mcp_gateway::cleanup_mcp_grants_after_settings_change(
                    &self.documents,
                    &self.secrets_dir,
                    &before_mcp_tools,
                    &after_mcp_tools,
                ) {
                    tracing::warn!(%error, "mcp-sign-in.grant-cleanup-failed");
                }
            }
        }
        let effective = self
            .effective(&prepared.disk)
            .map_err(|e| self.io_failure(&e, "read-secret"))?;
        #[cfg(feature = "native")]
        if crate::storage_cleanup::policy_changed(current, &prepared.disk) {
            self.cleanup_changed.notify_one();
        }
        *guard = Some(LastWrite {
            settings: prepared.disk,
            at: crate::platform::monotonic_ms(),
            revision: self.documents.revision(&self.settings_path),
        });
        let view = secrets::redact(&effective, references);
        if self.changes.receiver_count() > 0 {
            let other = secrets::redact(&effective, !references);
            let views = if references {
                (other, view.clone())
            } else {
                (view.clone(), other)
            };
            let _ = self.changes.send(views);
        }
        Ok(view)
    }
}
fn valid_account(value: &Value) -> bool {
    value.as_str().is_some_and(|s| {
        s.len() <= 253
            && s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
            && s.bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
    })
}

fn locked_mcp_server_setting(
    summary: &Value,
    project_id: Option<&str>,
    name: &str,
) -> Option<String> {
    let locked = summary["lockedSettings"].as_array()?;
    let env_exact = format!("mcpServers.{name}");
    let env_prefix = format!("{env_exact}.");
    let proj_prefixes = project_id.map(|pid| {
        let proj = format!("projectSettingsOverrides.{pid}");
        let proj_mcp = format!("{proj}.mcpServers");
        let proj_exact = format!("{proj_mcp}.{name}");
        let proj_prefix = format!("{proj_exact}.");
        (proj, proj_mcp, proj_exact, proj_prefix)
    });
    for key in locked.iter().filter_map(Value::as_str) {
        if key == "mcpServers" || key == env_exact || key.starts_with(&env_prefix) {
            return Some(key.to_owned());
        }
        if let Some((proj, proj_mcp, proj_exact, proj_prefix)) = &proj_prefixes {
            if key == "projectSettingsOverrides"
                || key == proj
                || key == proj_mcp
                || key == proj_exact
                || key.starts_with(proj_prefix)
            {
                return Some(key.to_owned());
            }
        }
    }
    None
}

fn extract_names(raw: Option<&Value>) -> Vec<Value> {
    raw.and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(schema::trim)
        .filter(|s| !s.is_empty())
        .map(|s| Value::String(s.to_owned()))
        .collect()
}

fn extract_project_disabled_skills(raw: Option<&Value>) -> serde_json::Map<String, Value> {
    let mut out = serde_json::Map::new();
    for (name, value) in raw.and_then(Value::as_object).into_iter().flatten() {
        let trimmed = schema::trim(name);
        if !trimmed.is_empty() {
            if let Some(flag) = value.as_bool() {
                out.insert(trimmed.to_owned(), Value::Bool(flag));
            }
        }
    }
    out
}

fn extract_mcp_tools_settings(raw: &Value) -> Value {
    let mcp_gateway_enabled = raw["mcpGatewayEnabled"].as_bool().unwrap_or(false);
    let mcp_servers = Value::Object(crate::mcp_gateway::normalize_mcp_servers_map(
        raw.get("mcpServers"),
    ));
    let disabled_skills = Value::Array(extract_names(raw.get("disabledSkills")));
    let mut projects = serde_json::Map::new();
    for (pid, entry) in raw["projectSettingsOverrides"]
        .as_object()
        .into_iter()
        .flatten()
    {
        let mut proj = serde_json::Map::new();
        if let Some(raw_servers) = entry.get("mcpServers") {
            let normalized = crate::mcp_gateway::normalize_mcp_servers_map(Some(raw_servers));
            if !normalized.is_empty() {
                proj.insert("mcpServers".into(), Value::Object(normalized));
            }
        }
        if let Some(raw_skills) = entry.get("disabledSkills") {
            let skills = extract_project_disabled_skills(Some(raw_skills));
            if !skills.is_empty() {
                proj.insert("disabledSkills".into(), Value::Object(skills));
            }
        }
        if !proj.is_empty() {
            projects.insert(pid.clone(), Value::Object(proj));
        }
    }
    json!({
        "mcpGatewayEnabled": mcp_gateway_enabled,
        "eagerMcpServers": extract_names(raw.get("eagerMcpServers")),
        "mcpServers": mcp_servers,
        "disabledSkills": disabled_skills,
        "projectSettingsOverrides": Value::Object(projects),
    })
}

fn apply_mcp_tools_to_raw(raw: &mut Value, disk_tools: &Value, project_id: Option<&str>) {
    let Some(raw_obj) = raw.as_object_mut() else {
        return;
    };
    if let Some(pid) = project_id {
        let next_servers = disk_tools["projectSettingsOverrides"]
            .get(pid)
            .and_then(|p| p.get("mcpServers"))
            .and_then(Value::as_object)
            .filter(|m| !m.is_empty())
            .cloned();
        match next_servers {
            Some(map) => {
                if !raw_obj
                    .get("projectSettingsOverrides")
                    .is_some_and(Value::is_object)
                {
                    raw_obj.insert("projectSettingsOverrides".into(), json!({}));
                }
                if let Some(projects_obj) = raw_obj
                    .get_mut("projectSettingsOverrides")
                    .and_then(Value::as_object_mut)
                {
                    if !projects_obj.get(pid).is_some_and(Value::is_object) {
                        projects_obj.insert(pid.to_owned(), json!({}));
                    }
                    if let Some(proj_obj) = projects_obj.get_mut(pid).and_then(Value::as_object_mut)
                    {
                        proj_obj.insert("mcpServers".into(), Value::Object(map));
                    }
                }
            }
            None => {
                if let Some(projects_obj) = raw_obj
                    .get_mut("projectSettingsOverrides")
                    .and_then(Value::as_object_mut)
                {
                    if let Some(proj_obj) = projects_obj.get_mut(pid).and_then(Value::as_object_mut)
                    {
                        proj_obj.shift_remove("mcpServers");
                        if proj_obj.is_empty() {
                            projects_obj.shift_remove(pid);
                        }
                    }
                    if projects_obj.is_empty() {
                        raw_obj.shift_remove("projectSettingsOverrides");
                    }
                }
            }
        }
    } else {
        if disk_tools["eagerMcpServers"]
            .as_array()
            .is_some_and(|names| !names.is_empty())
        {
            raw_obj.insert(
                "eagerMcpServers".into(),
                disk_tools["eagerMcpServers"].clone(),
            );
        } else {
            raw_obj.shift_remove("eagerMcpServers");
        }
        let next_servers = disk_tools
            .get("mcpServers")
            .and_then(Value::as_object)
            .filter(|m| !m.is_empty())
            .cloned();
        match next_servers {
            Some(map) => {
                raw_obj.insert("mcpServers".into(), Value::Object(map));
            }
            None => {
                raw_obj.shift_remove("mcpServers");
            }
        }
    }
}

#[cfg(test)]
mod source_revision_tests {
    use super::Settings;
    use crate::persistence::{DocumentStore, MemoryStore, WriteMode};
    use std::{path::Path, sync::Arc};

    #[test]
    fn the_fork_refresh_interval_override_is_kept_and_resolved() {
        let documents = Arc::new(MemoryStore::new());
        let settings = Settings::open_plane(Path::new("/plane"), documents, None).unwrap();
        let custom = |overrides: serde_json::Value| {
            serde_json::json!({"patch": {"backgroundActivity": {
                "profile": "custom", "baseProfile": "balanced", "overrides": overrides}}})
        };
        let resolved = |settings: &Settings| {
            crate::settings::mutations::resolved_background_activity(&settings.internal().unwrap())
                ["linkedPullRequestRefreshInterval"]
                .clone()
        };
        assert_eq!(resolved(&settings), 300_000);
        let saved = settings
            .update(
                &custom(serde_json::json!({"linkedPullRequestRefreshInterval": 0})),
                true,
            )
            .unwrap();
        assert_eq!(
            saved["backgroundActivity"],
            serde_json::json!({"schemaVersion": 1, "profile": "custom", "baseProfile": "balanced",
                               "overrides": {"linkedPullRequestRefreshInterval": 0}})
        );
        assert_eq!(resolved(&settings), 0);
        // Upstream values equal to another preset still collapse into it when the fork value
        // is left at the base preset, as they do on the reference server.
        let performance = serde_json::json!({
            "automaticGitFetchInterval": 15_000, "providerHealthRefreshInterval": 60_000,
            "hostPowerMonitorIdleInterval": 120_000, "pauseWhenHostLowPower": false,
            "pauseWhenClientLowPower": false});
        let saved = settings.update(&custom(performance), true).unwrap();
        assert_eq!(saved["backgroundActivity"]["profile"], "performance");
        assert_eq!(resolved(&settings), 120_000);
    }

    #[test]
    fn the_fork_jujutsu_switch_is_saved_and_read_back() {
        let documents = Arc::new(MemoryStore::new());
        let dir = Path::new("/plane");
        let settings = Settings::open_plane(dir, documents.clone(), None).unwrap();
        let jujutsu = |settings: &Settings| settings.internal().unwrap()["enableJujutsu"].clone();
        let on_disk = || {
            let bytes = documents.read(&dir.join("settings.json")).unwrap();
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["enableJujutsu"].clone()
        };
        assert_eq!(jujutsu(&settings), true);

        let saved = settings
            .update(
                &serde_json::json!({"patch": {"enableJujutsu": false}}),
                true,
            )
            .unwrap();
        assert_eq!(saved["enableJujutsu"], false);
        assert_eq!(on_disk(), false);
        let reopened = Settings::open_plane(dir, documents.clone(), None).unwrap();
        assert_eq!(jujutsu(&reopened), false);

        reopened
            .update(&serde_json::json!({"patch": {"enableJujutsu": true}}), true)
            .unwrap();
        assert_eq!(jujutsu(&reopened), true);
        assert_eq!(
            on_disk(),
            serde_json::Value::Null,
            "the default is not written"
        );
        assert!(reopened
            .update(
                &serde_json::json!({"patch": {"enableJujutsu": "yes"}}),
                true
            )
            .is_err());
    }

    #[test]
    fn source_revisions_change_with_the_settings_or_a_secret() {
        let documents = Arc::new(MemoryStore::new());
        let dir = Path::new("/plane");
        let settings = Settings::open_plane(dir, documents.clone(), None).unwrap();
        let first = settings.source_revisions();
        assert_eq!(settings.source_revisions(), first, "nothing changed");
        documents
            .write(&dir.join("settings.json"), b"{}", WriteMode::Replace)
            .unwrap();
        let second = settings.source_revisions();
        assert_ne!(second, first, "the settings file changed");
        documents
            .write(
                &dir.join("secrets").join("token.bin"),
                b"x",
                WriteMode::Replace,
            )
            .unwrap();
        assert_ne!(settings.source_revisions(), second, "a secret was written");
    }

    #[test]
    fn setting_eager_membership_is_idempotent_and_preserves_other_servers() {
        let documents = Arc::new(MemoryStore::new());
        let dir = Path::new("/plane");
        let settings = Settings::open_plane(dir, documents.clone(), None).unwrap();
        settings
            .update(
                &serde_json::json!({"patch":{"eagerMcpServers":["other"]}}),
                true,
            )
            .unwrap();
        for eager in [true, true, false] {
            settings.update(&serde_json::json!({"patch":{"setMcpServerEager":{"name":"watcher","eager":eager}}}),true).unwrap();
            let reopened = Settings::open_plane(dir, documents.clone(), None).unwrap();
            let expected = if eager {
                serde_json::json!(["other", "watcher"])
            } else {
                serde_json::json!(["other"])
            };
            assert_eq!(reopened.internal().unwrap()["eagerMcpServers"], expected);
            assert_eq!(
                reopened.mcp_tools_settings().unwrap()["eagerMcpServers"],
                expected
            );
        }
    }

    #[test]
    fn project_server_patch_replaces_just_one_entry_and_preserves_other_overrides() {
        use serde_json::json;
        let documents = Arc::new(MemoryStore::new());
        let dir = Path::new("/plane");
        let settings = Settings::open_plane(dir, documents.clone(), None).unwrap();
        settings
            .update(
                &json!({"patch":{"eagerMcpServers":["counter"], "projectSettingsOverrides":{"p":{
                    "defaultAutoPull":true, "mcpServers":{"other":{"enabled":false}}
                }}}}),
                true,
            )
            .unwrap();
        let server = json!({"enabled":true,"eager":false,"transport":{
            "type":"stdio", "command":"example", "args":[], "env":[]
        }});
        let patch = json!({"patch":{"setProjectMcpServer":{"projectId":"p","name":"counter","server":server}}});
        let decoded = super::schema::request(&patch).unwrap();
        assert_eq!(
            decoded["patch"]["setProjectMcpServer"]["server"]["eager"],
            false
        );
        settings.update(&decoded, true).unwrap();
        let reopened = Settings::open_plane(dir, documents, None).unwrap();
        let current = reopened.internal().unwrap();
        let project = &current["projectSettingsOverrides"]["p"];
        assert_eq!(project["defaultAutoPull"], true);
        assert_eq!(project["mcpServers"]["other"]["enabled"], false);
        assert_eq!(project["mcpServers"]["counter"], server);
        assert!(!crate::mcp_gateway::mcp_server_starts_eagerly(
            &reopened.mcp_tools_settings().unwrap(),
            Some("p"),
            "counter"
        ));
        assert_eq!(current["eagerMcpServers"], json!(["counter"]));
        let mut legacy = decoded;
        let edit = &mut legacy["patch"]["setProjectMcpServer"]["server"];
        edit.as_object_mut().unwrap().remove("eager");
        edit["transport"]["command"] = json!("edited");
        reopened.update(&legacy, true).unwrap();
        let updated = reopened.internal().unwrap();
        let edited = &updated["projectSettingsOverrides"]["p"]["mcpServers"]["counter"];
        assert_eq!(edited["transport"]["command"], "edited");
        assert_eq!(edited["eager"], false);
        reopened
            .update(
                &json!({"patch":{"removeProjectMcpServer":{"projectId":"p","name":"counter"}}}),
                true,
            )
            .unwrap();
        let after = reopened.internal().unwrap();
        assert!(after["projectSettingsOverrides"]["p"]["mcpServers"]
            .get("counter")
            .is_none());
        assert_eq!(
            after["projectSettingsOverrides"]["p"]["mcpServers"]["other"]["enabled"],
            false
        );
    }

    #[test]
    fn disabling_the_mcp_gateway_survives_reopening_settings() {
        let documents = Arc::new(MemoryStore::new());
        let dir = Path::new("/plane");
        let settings = Settings::open_plane(dir, documents.clone(), None).unwrap();
        assert_eq!(settings.internal().unwrap()["mcpGatewayEnabled"], false);
        for enabled in [true, false] {
            let patch = serde_json::json!({ "patch": { "mcpGatewayEnabled": enabled } });
            settings.update(&patch, true).unwrap();
            let reopened = Settings::open_plane(dir, documents.clone(), None).unwrap();
            assert_eq!(
                reopened.mcp_tools_settings().unwrap()["mcpGatewayEnabled"],
                enabled
            );
            assert_eq!(reopened.internal().unwrap()["mcpGatewayEnabled"], enabled);
        }
    }

    #[test]
    fn gateway_honors_managed_limits_and_legacy_locks() {
        use serde_json::json;
        for mut policy in [
            json!({"limits":{"mcpGateway":false}}),
            json!({"settings":{"mcpGatewayEnabled":{"value":false,"locked":true}}}),
        ] {
            let documents = Arc::new(MemoryStore::new());
            let dir = Path::new("/plane");
            let settings = Settings::open_plane(dir, documents.clone(), None).unwrap();
            let patch = json!({"patch":{"mcpGatewayEnabled":true}});
            settings.update(&patch, true).unwrap();
            policy["schemaVersion"] = json!(1);
            policy["organization"] = json!("Test Org");
            let managed = Settings::open_plane(dir, documents.clone(), Some(policy)).unwrap();
            assert_eq!(managed.internal().unwrap()["mcpGatewayEnabled"], false);
            assert_eq!(
                managed.mcp_tools_settings().unwrap()["mcpGatewayEnabled"],
                false
            );
            assert_eq!(
                managed.update(&patch, true).unwrap_err()["operation"],
                "write-managed-setting"
            );
            assert_eq!(
                settings.mcp_tools_settings().unwrap()["mcpGatewayEnabled"],
                true
            );
        }
    }

    #[test]
    fn managed_startup_set_cannot_be_bypassed_by_a_toggle_or_project() {
        use serde_json::json;
        let policy = json!({"schemaVersion":1, "organization":"Test Org", "settings":{
            "eagerMcpServers":{"value":["watcher"],"locked":true}
        }});
        let settings = Settings::open_plane(
            Path::new("/plane"),
            Arc::new(MemoryStore::new()),
            Some(policy),
        )
        .unwrap();
        let patch = json!({"patch":{"setMcpServerEager":{"name":"watcher","eager":false}}});
        assert_eq!(
            settings.update(&patch, true).unwrap_err()["operation"],
            "write-managed-setting"
        );
        let project = json!({"patch":{"setProjectMcpServer":{
            "projectId":"project","name":"watcher","server":{
                "enabled":true,"eager":false,
                "transport":{"type":"stdio","command":"watch","args":[],"env":[]}
            }
        }}});
        assert_eq!(
            settings.update(&project, true).unwrap_err()["operation"],
            "write-managed-setting"
        );
        let mut tools = settings.mcp_tools_settings().unwrap();
        tools["projectSettingsOverrides"]["project"]["mcpServers"]["watcher"] =
            json!({"eager":false,"transport":{"type":"stdio","command":"watch"}});
        assert!(crate::mcp_gateway::mcp_server_starts_eagerly(
            &tools,
            Some("project"),
            "watcher"
        ));
    }

    #[test]
    fn locked_mcp_server_setting_matches_exact_and_nested_paths() {
        use super::locked_mcp_server_setting;
        use serde_json::json;

        let summary = json!({
            "lockedSettings": [
                "mcpServers.linear",
                "mcpServers.github.enabled",
                "projectSettingsOverrides.proj-1.mcpServers.docs"
            ]
        });
        assert_eq!(
            locked_mcp_server_setting(&summary, None, "linear").as_deref(),
            Some("mcpServers.linear")
        );
        assert_eq!(
            locked_mcp_server_setting(&summary, None, "github").as_deref(),
            Some("mcpServers.github.enabled")
        );
        assert_eq!(locked_mcp_server_setting(&summary, None, "docs"), None);
        assert_eq!(
            locked_mcp_server_setting(&summary, Some("proj-1"), "docs").as_deref(),
            Some("projectSettingsOverrides.proj-1.mcpServers.docs")
        );
        assert_eq!(
            locked_mcp_server_setting(&summary, Some("proj-2"), "docs"),
            None
        );
        assert_eq!(
            locked_mcp_server_setting(&summary, Some("proj-2"), "linear").as_deref(),
            Some("mcpServers.linear")
        );
    }

    #[test]
    fn update_mcp_server_coerces_non_object_project_settings_overrides() {
        use serde_json::json;

        let documents = Arc::new(MemoryStore::new());
        let dir = Path::new("/plane-null-overrides");
        let settings = Settings::open_plane(dir, documents.clone(), None).unwrap();

        // Case 1: `"projectSettingsOverrides": null` in settings.json.
        documents
            .write(
                &dir.join("settings.json"),
                br#"{"projectSettingsOverrides": null}"#,
                WriteMode::Replace,
            )
            .unwrap();
        let entry = json!({
            "enabled": true,
            "transport": { "type": "stdio", "command": "npx", "args": [], "env": [] }
        });
        settings
            .update_mcp_server(Some("proj-1"), "docs", Some(&entry))
            .unwrap();
        let reloaded = settings.mcp_tools_settings().unwrap();
        assert_eq!(
            reloaded["projectSettingsOverrides"]["proj-1"]["mcpServers"]["docs"]["transport"]
                ["command"],
            "npx"
        );

        // Case 2: `"projectSettingsOverrides": { "proj-2": null }`.
        documents
            .write(
                &dir.join("settings.json"),
                br#"{"projectSettingsOverrides": {"proj-2": null}}"#,
                WriteMode::Replace,
            )
            .unwrap();
        settings
            .update_mcp_server(Some("proj-2"), "docs", Some(&entry))
            .unwrap();
        let reloaded2 = settings.mcp_tools_settings().unwrap();
        assert_eq!(
            reloaded2["projectSettingsOverrides"]["proj-2"]["mcpServers"]["docs"]["transport"]
                ["command"],
            "npx"
        );
    }
}

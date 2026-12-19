//! MCP Gateway RPCs (`mcpGateway.*`), Agent Tools RPCs (`tools.*`),
//! OAuth client sign-in for upstream HTTP MCP servers, server icon lookup,
//! and thread tool-override / MCP server secret helpers (T3 Code v0.1.15).

#[cfg(feature = "native")]
#[path = "mcp_gateway/relay.rs"]
pub(crate) mod relay;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use regex::Regex;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::LazyLock;
use url::Url;

#[cfg(feature = "native")]
use crate::persistence::{DocumentStore, WriteMode};
#[cfg(feature = "native")]
use crate::rpc_protocol::Reply;
#[cfg(feature = "native")]
use crate::AppState;
#[cfg(feature = "native")]
use futures_util::StreamExt;
#[cfg(feature = "native")]
use std::path::{Path, PathBuf};
#[cfg(feature = "native")]
use std::sync::{Arc, Mutex, Weak};
#[cfg(feature = "native")]
use std::time::Duration;

// ── Constants & validation ──────────────────────────────────────────

const MCP_SERVER_NAME_MAX_CHARS: usize = 48;
const RESERVED_MCP_SERVER_NAMES: &[&str] = &["t3-code", "t3-code-direct"];

static MCP_SERVER_NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9_-]*$").expect("valid regex"));

/// `${NAME}` and `${NAME:-default}`, and `${env:NAME}` / `${env:NAME:-default}`.
static ENV_REFERENCE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\$\{(?:env:)?([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}").expect("valid regex")
});

/// Only a plain reference, alone or after an auth scheme: a fallback (`${TOKEN:-sk-...}`)
/// or other text beside it can hold the secret itself.
static PLAIN_AGENT_REFERENCE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:(?:Bearer|Basic|Token) )?\$\{(?:env:)?[A-Za-z_][A-Za-z0-9_]*\}$")
        .expect("valid regex")
});

/// Validates an `McpServerName` as defined in `packages/contracts/src/agentTools.ts`.
pub(crate) fn validate_mcp_server_name(raw: &str) -> Result<String, String> {
    let trimmed = crate::settings::schema::trim(raw);
    if trimmed.is_empty() {
        return Err("Expected a non-blank string".into());
    }
    if trimmed.encode_utf16().count() > MCP_SERVER_NAME_MAX_CHARS {
        return Err(format!(
            "Expected a value with a length of at most {MCP_SERVER_NAME_MAX_CHARS}"
        ));
    }
    if !MCP_SERVER_NAME_RE.is_match(trimmed) {
        return Err("Expected a string matching the RegExp ^[a-z][a-z0-9_-]*$".into());
    }
    if RESERVED_MCP_SERVER_NAMES.contains(&trimmed) {
        return Err(format!("\"{trimmed}\" is reserved for T3 Code."));
    }
    Ok(trimmed.to_owned())
}

// ── ThreadToolOverrides ─────────────────────────────────────────────

/// Validates and normalizes `ThreadToolOverrides`:
/// `{ mcpServers?: Record<TrimmedNonEmptyString, boolean>, skills?: Record<TrimmedNonEmptyString, boolean> }`.
pub(crate) fn validate_tool_overrides(value: &Value) -> Result<Value, String> {
    let Some(obj) = value.as_object() else {
        return Err("Expected object\n  at [\"toolOverrides\"]".into());
    };
    let mut out = Map::new();
    for field in ["mcpServers", "skills"] {
        if let Some(raw) = obj.get(field) {
            let Some(map) = raw.as_object() else {
                return Err(format!(
                    "Expected object\n  at [\"toolOverrides\"][\"{field}\"]"
                ));
            };
            let mut clean = Map::new();
            for (k, v) in map {
                let key = crate::settings::schema::trim(k);
                if key.is_empty() {
                    return Err(format!(
                        "Expected a non-blank string\n  at [\"toolOverrides\"][\"{field}\"][{}]",
                        json!(k)
                    ));
                }
                let Some(flag) = v.as_bool() else {
                    return Err(format!(
                        "Expected boolean\n  at [\"toolOverrides\"][\"{field}\"][{}]",
                        json!(k)
                    ));
                };
                clean.insert(key.to_owned(), Value::Bool(flag));
            }
            out.insert(field.to_owned(), Value::Object(clean));
        }
    }
    Ok(Value::Object(out))
}

fn switches_equal(left: Option<&Value>, right: Option<&Value>) -> bool {
    let left_map = left.and_then(Value::as_object);
    let right_map = right.and_then(Value::as_object);
    let left_len = left_map.map_or(0, Map::len);
    let right_len = right_map.map_or(0, Map::len);
    if left_len != right_len {
        return false;
    }
    match (left_map, right_map) {
        (Some(l), Some(r)) => l.iter().all(|(k, v)| r.get(k) == Some(v)),
        _ => true,
    }
}

/// Equal overrides whatever their key order; absent and empty read alike.
pub(crate) fn thread_tool_overrides_equal(left: Option<&Value>, right: Option<&Value>) -> bool {
    let l = left.filter(|v| v.is_object());
    let r = right.filter(|v| v.is_object());
    switches_equal(
        l.and_then(|v| v.get("mcpServers")),
        r.and_then(|v| v.get("mcpServers")),
    ) && switches_equal(
        l.and_then(|v| v.get("skills")),
        r.and_then(|v| v.get("skills")),
    )
}

// ── Agent Tools Resolution & Listing ────────────────────────────────

/// What a row shows for a server: its command line or URL, never a secret.
pub(crate) fn mcp_server_transport_summary(transport: &Value) -> String {
    if transport["type"] == "stdio" {
        let mut parts = Vec::new();
        if let Some(cmd) = transport["command"].as_str() {
            parts.push(cmd);
        }
        if let Some(args) = transport["args"].as_array() {
            for arg in args {
                if let Some(s) = arg.as_str() {
                    parts.push(s);
                }
            }
        }
        parts.join(" ")
    } else {
        transport["url"].as_str().unwrap_or_default().to_owned()
    }
}

/// Variables as a provider needs them; a redacted value that never materialized is dropped.
pub(crate) fn mcp_server_variable_record(variables: &Value) -> BTreeMap<String, String> {
    let mut record = BTreeMap::new();
    for variable in variables.as_array().into_iter().flatten() {
        let Some(name) = variable["name"].as_str() else {
            continue;
        };
        let value = variable["value"].as_str().unwrap_or_default();
        if variable["valueRedacted"] == true && value.is_empty() {
            continue;
        }
        record.insert(name.to_owned(), value.to_owned());
    }
    record
}

pub(crate) fn is_skill_disabled(disabled_skills: &[String], name: &str) -> bool {
    let lowered = name.to_lowercase();
    disabled_skills
        .iter()
        .any(|entry| entry.to_lowercase() == lowered)
}

/// The environment's servers with a project's entries applied by name.
pub(crate) fn merge_project_mcp_servers(
    environment: &Value,
    project: Option<&Value>,
) -> BTreeMap<String, Value> {
    let mut merged = BTreeMap::new();
    if let Some(env_map) = environment.as_object() {
        for (name, config) in env_map {
            merged.insert(name.clone(), config.clone());
        }
    }
    if let Some(proj_map) = project.and_then(Value::as_object) {
        for (name, entry) in proj_map {
            let enabled = entry["enabled"].as_bool().unwrap_or(true);
            if let Some(transport) = entry.get("transport").filter(|v| v.is_object()) {
                merged.insert(
                    name.clone(),
                    json!({ "enabled": enabled, "transport": transport }),
                );
            } else if let Some(inherited) = environment.get(name).filter(|v| v.is_object()) {
                let mut updated = inherited.clone();
                updated["enabled"] = json!(enabled);
                merged.insert(name.clone(), updated);
            }
        }
    }
    merged
}

/// The environment's disabled skills with a project's per-name switches applied.
pub(crate) fn merge_project_disabled_skills(
    environment: &[String],
    project: Option<&Value>,
) -> Vec<String> {
    let mut disabled: HashMap<String, String> = environment
        .iter()
        .map(|name| (name.to_lowercase(), name.clone()))
        .collect();
    if let Some(proj_map) = project.and_then(Value::as_object) {
        for (name, off) in proj_map {
            let key = name.to_lowercase();
            if off.as_bool() == Some(true) {
                disabled.entry(key).or_insert_with(|| name.clone());
            } else if off.as_bool() == Some(false) {
                disabled.remove(&key);
            }
        }
    }
    let mut result: Vec<String> = disabled.into_values().collect();
    result.sort();
    result
}

/// Applies thread tool overrides on top of project-resolved tools.
pub(crate) fn apply_thread_tool_overrides(
    project_servers: &BTreeMap<String, Value>,
    project_disabled_skills: &[String],
    overrides: Option<&Value>,
) -> (BTreeMap<String, Value>, Vec<String>) {
    let Some(overrides) = overrides.filter(|v| v.is_object()) else {
        return (project_servers.clone(), project_disabled_skills.to_vec());
    };
    let server_switches = overrides.get("mcpServers").and_then(Value::as_object);
    let skill_switches = overrides.get("skills").and_then(Value::as_object);
    if server_switches.is_none_or(Map::is_empty) && skill_switches.is_none_or(Map::is_empty) {
        return (project_servers.clone(), project_disabled_skills.to_vec());
    }
    let mut servers = BTreeMap::new();
    for (name, config) in project_servers {
        let mut next = config.clone();
        if let Some(on) = server_switches
            .and_then(|m| m.get(name))
            .and_then(Value::as_bool)
        {
            next["enabled"] = json!(on);
        }
        servers.insert(name.clone(), next);
    }
    let disabled_skills = if let Some(skills) = skill_switches {
        let mut inverted = Map::new();
        for (name, on) in skills {
            if let Some(flag) = on.as_bool() {
                inverted.insert(name.clone(), json!(!flag));
            }
        }
        merge_project_disabled_skills(project_disabled_skills, Some(&Value::Object(inverted)))
    } else {
        project_disabled_skills.to_vec()
    };
    (servers, disabled_skills)
}

/// Matches `resolveAgentTools.ts::listAgentTools`.
pub(crate) fn list_agent_tools(
    tools_settings: &Value,
    project_id: Option<&str>,
    overrides: Option<&Value>,
    providers: &[Value],
    cwd: Option<&str>,
) -> Value {
    let env_servers = &tools_settings["mcpServers"];
    let env_disabled: Vec<String> = tools_settings["disabledSkills"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    let project_entry =
        project_id.and_then(|id| tools_settings["projectSettingsOverrides"].get(id));
    let project_mcp_overrides = project_entry.and_then(|e| e.get("mcpServers"));
    let project_skill_overrides = project_entry.and_then(|e| e.get("disabledSkills"));

    let project_servers = merge_project_mcp_servers(env_servers, project_mcp_overrides);
    let project_disabled = merge_project_disabled_skills(&env_disabled, project_skill_overrides);
    let (effective_servers, effective_disabled) =
        apply_thread_tool_overrides(&project_servers, &project_disabled, overrides);

    let mut mcp_servers: Vec<Value> = project_servers
        .iter()
        .map(|(name, server)| {
            let own_has_transport = project_mcp_overrides
                .and_then(Value::as_object)
                .and_then(|m| m.get(name))
                .and_then(|e| e.get("transport"))
                .is_some_and(Value::is_object);
            let settings_enabled = server["enabled"].as_bool().unwrap_or(true);
            let enabled = effective_servers
                .get(name)
                .and_then(|s| s["enabled"].as_bool())
                .unwrap_or(settings_enabled);
            json!({
                "name": name,
                "summary": mcp_server_transport_summary(&server["transport"]),
                "definedBy": if own_has_transport { "project" } else { "settings" },
                "settingsEnabled": settings_enabled,
                "enabled": enabled,
            })
        })
        .collect();
    mcp_servers.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));

    struct SkillAccum {
        name: String,
        description: Option<String>,
        providers: Vec<String>,
    }
    let mut skills_map: HashMap<String, SkillAccum> = HashMap::new();
    for provider in providers {
        let Some(instance_id) = provider["instanceId"].as_str() else {
            continue;
        };
        let workspace_skills = cwd.and_then(|target_cwd| {
            provider["workspaceSnapshots"]
                .as_array()
                .and_then(|snaps| snaps.iter().find(|s| s["cwd"].as_str() == Some(target_cwd)))
                .and_then(|snap| snap["skills"].as_array())
        });
        let source_skills = workspace_skills.or_else(|| provider["skills"].as_array());
        for skill in source_skills.into_iter().flatten() {
            if skill["enabled"].as_bool() != Some(true) {
                continue;
            }
            let Some(name) = skill["name"].as_str() else {
                continue;
            };
            let key = name.to_lowercase();
            let entry = skills_map.entry(key).or_insert_with(|| SkillAccum {
                name: name.to_owned(),
                description: skill["description"].as_str().map(str::to_owned),
                providers: Vec::new(),
            });
            if !entry.providers.iter().any(|p| p == instance_id) {
                entry.providers.push(instance_id.to_owned());
            }
        }
    }

    let mut skills: Vec<Value> = skills_map
        .into_values()
        .map(|skill| {
            let settings_enabled = !is_skill_disabled(&project_disabled, &skill.name);
            let enabled = !is_skill_disabled(&effective_disabled, &skill.name);
            let mut obj = Map::new();
            obj.insert("name".into(), json!(skill.name));
            if let Some(desc) = skill.description {
                obj.insert("description".into(), json!(desc));
            }
            obj.insert("providers".into(), json!(skill.providers));
            obj.insert("settingsEnabled".into(), json!(settings_enabled));
            obj.insert("enabled".into(), json!(enabled));
            Value::Object(obj)
        })
        .collect();
    skills.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));

    json!({
        "mcpServers": mcp_servers,
        "skills": skills,
    })
}

// ── Upstream Destination & Environment References ───────────────────

fn is_loopback_host(hostname: &str) -> bool {
    let host = hostname
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(hostname);
    if host == "localhost" || host.ends_with(".localhost") {
        return true;
    }
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return match ip {
            std::net::IpAddr::V4(v4) => v4.octets()[0] == 127,
            std::net::IpAddr::V6(v6) => v6.is_loopback(),
        };
    }
    host == "::1"
}

/// Where T3 may send an upstream credential: HTTPS anywhere, plain HTTP only to this machine.
/// A URL with userinfo is refused.
pub(crate) fn parse_credential_destination(text: &str) -> Option<Url> {
    let url = Url::parse(text).ok()?;
    if !url.username().is_empty() || url.password().is_some() {
        return None;
    }
    match url.scheme() {
        "https" => Some(url),
        "http" => url.host_str().is_some_and(is_loopback_host).then_some(url),
        _ => None,
    }
}

/// Expands `${NAME}`, `${NAME:-default}`, `${env:NAME}`, `${env:NAME:-default}` on a single
/// server's transport. Returns `None` if any referenced variable without a fallback is unset.
pub(crate) fn expand_server_environment_references(
    transport: &Value,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Option<Value> {
    let mut unset = false;
    let mut expand_str = |value: &str| -> String {
        ENV_REFERENCE_RE
            .replace_all(value, |caps: &regex::Captures<'_>| {
                let name = &caps[1];
                let fallback = caps.get(2).map(|m| m.as_str());
                let variable = lookup(name);
                if let Some(fb) = fallback {
                    match variable {
                        Some(v) if !v.is_empty() => v,
                        _ => fb.to_owned(),
                    }
                } else {
                    match variable {
                        Some(v) => v,
                        None => {
                            unset = true;
                            String::new()
                        }
                    }
                }
            })
            .into_owned()
    };
    let mut out = transport.clone();
    match out["type"].as_str() {
        Some("stdio") => {
            if let Some(cmd) = out["command"].as_str() {
                let expanded = expand_str(cmd);
                out["command"] = json!(expanded);
            }
            if let Some(args) = out["args"].as_array_mut() {
                for arg in args.iter_mut() {
                    if let Some(s) = arg.as_str() {
                        *arg = json!(expand_str(s));
                    }
                }
            }
            if let Some(env) = out["env"].as_array_mut() {
                for var in env.iter_mut() {
                    if let Some(s) = var["value"].as_str() {
                        var["value"] = json!(expand_str(s));
                    }
                }
            }
        }
        Some("http") => {
            if let Some(url) = out["url"].as_str() {
                let expanded = expand_str(url);
                out["url"] = json!(expanded);
            }
            if let Some(headers) = out["headers"].as_array_mut() {
                for var in headers.iter_mut() {
                    if let Some(s) = var["value"].as_str() {
                        var["value"] = json!(expand_str(s));
                    }
                }
            }
            if let Some(oauth) = out.get_mut("oauth").and_then(Value::as_object_mut) {
                if let Some(cid) = oauth.get("clientId").and_then(Value::as_str) {
                    let expanded = expand_str(cid);
                    oauth.insert("clientId".into(), json!(expanded));
                }
                if let Some(cs) = oauth.get_mut("clientSecret").and_then(Value::as_object_mut) {
                    if let Some(val) = cs.get("value").and_then(Value::as_str) {
                        let expanded = expand_str(val);
                        cs.insert("value".into(), json!(expanded));
                    }
                }
            }
        }
        _ => {}
    }
    if unset {
        None
    } else {
        Some(out)
    }
}

// ── MCP Server Secrets (matching mcpServerSecrets.ts) ───────────────

fn b64url(value: &str) -> String {
    URL_SAFE_NO_PAD.encode(value.as_bytes())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum McpSecretOwner {
    Environment,
    Project(String),
}

pub(crate) fn mcp_server_secret_name(
    owner: &McpSecretOwner,
    server: &str,
    variable_kind: &str,
    variable: &str,
) -> String {
    let owner_part = match owner {
        McpSecretOwner::Environment => "env".to_owned(),
        McpSecretOwner::Project(id) => format!("project-{}", b64url(id)),
    };
    format!(
        "mcp-{owner_part}-{}-{variable_kind}-{}",
        b64url(server),
        b64url(variable)
    )
}

/// Normalizes shorthand MCP server entries (`{command, args, env}` or `{url, headers, oauth}`)
/// into T3's canonical `{enabled, transport}` shape (matching `readMcpServerSnippet`).
pub(crate) fn normalize_mcp_server_snippet(entry: &Value) -> Value {
    let Some(obj) = entry.as_object() else {
        return entry.clone();
    };
    if obj.contains_key("transport") {
        let mut out = obj.clone();
        out.entry("enabled".to_owned()).or_insert(json!(true));
        if let Some(t) = out.get_mut("transport").and_then(Value::as_object_mut) {
            if t.get("type").and_then(Value::as_str) == Some("stdio") {
                t.entry("args".to_owned()).or_insert_with(|| json!([]));
                t.entry("env".to_owned()).or_insert_with(|| json!([]));
            } else if t.get("type").and_then(Value::as_str) == Some("http") {
                t.entry("headers".to_owned()).or_insert_with(|| json!([]));
            }
        }
        return Value::Object(out);
    }
    let enabled = obj.get("enabled").and_then(Value::as_bool).unwrap_or(true);
    let to_vars = |raw: Option<&Value>, sensitive: bool| -> Value {
        let Some(map) = raw.and_then(Value::as_object) else {
            return json!([]);
        };
        Value::Array(
            map.iter()
                .filter_map(|(name, v)| {
                    Some(json!({
                        "name": name,
                        "value": v.as_str()?,
                        "sensitive": sensitive,
                    }))
                })
                .collect(),
        )
    };
    if let Some(cmd) = obj.get("command").and_then(Value::as_str) {
        let args = obj
            .get("args")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        return json!({
            "enabled": enabled,
            "transport": {
                "type": "stdio",
                "command": cmd,
                "args": args,
                "env": to_vars(obj.get("env"), false),
            }
        });
    }
    let url = obj
        .get("url")
        .or_else(|| obj.get("serverUrl"))
        .and_then(Value::as_str);
    if let Some(url) = url {
        let mut transport = json!({
            "type": "http",
            "url": url,
            "headers": to_vars(obj.get("headers"), true),
        });
        if let Some(oauth) = obj.get("oauth").and_then(Value::as_object) {
            let mut next_oauth = oauth.clone();
            if let Some(secret) = oauth.get("clientSecret").and_then(Value::as_str) {
                next_oauth.insert(
                    "clientSecret".into(),
                    json!({ "value": secret, "sensitive": true }),
                );
            }
            transport["oauth"] = Value::Object(next_oauth);
        }
        return json!({ "enabled": enabled, "transport": transport });
    }
    if obj.contains_key("enabled") {
        return json!({ "enabled": enabled });
    }
    entry.clone()
}

pub(crate) fn normalize_mcp_servers_map(raw: Option<&Value>) -> Map<String, Value> {
    let mut out = Map::new();
    if let Some(map) = raw.and_then(Value::as_object) {
        for (name, entry) in map {
            out.insert(name.clone(), normalize_mcp_server_snippet(entry));
        }
    }
    out
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum McpSecretChange {
    Write { secret_name: String, value: String },
    Copy { secret_name: String, from: String },
    Remove { secret_name: String },
}

fn collect_stored_mcp_secrets(settings: &Value, out: &mut HashMap<String, (String, bool)>) {
    let mut visit_servers = |owner: McpSecretOwner, map: Option<&Map<String, Value>>| {
        let Some(map) = map else { return };
        for (server, entry) in map {
            let Some(transport) = entry.get("transport") else {
                continue;
            };
            match transport["type"].as_str() {
                Some("stdio") => {
                    for var in transport["env"].as_array().into_iter().flatten() {
                        if var["sensitive"] == true {
                            if let Some(name) = var["name"].as_str() {
                                let key = mcp_server_secret_name(&owner, server, "env", name);
                                out.insert(
                                    key,
                                    (
                                        var["value"].as_str().unwrap_or_default().to_owned(),
                                        var["valueRedacted"] == true,
                                    ),
                                );
                            }
                        }
                    }
                }
                Some("http") => {
                    for var in transport["headers"].as_array().into_iter().flatten() {
                        if var["sensitive"] == true {
                            if let Some(name) = var["name"].as_str() {
                                let key = mcp_server_secret_name(&owner, server, "header", name);
                                out.insert(
                                    key,
                                    (
                                        var["value"].as_str().unwrap_or_default().to_owned(),
                                        var["valueRedacted"] == true,
                                    ),
                                );
                            }
                        }
                    }
                    if let Some(cs) = transport["oauth"].get("clientSecret") {
                        if cs["sensitive"] == true {
                            let key =
                                mcp_server_secret_name(&owner, server, "oauth", "clientSecret");
                            out.insert(
                                key,
                                (
                                    cs["value"].as_str().unwrap_or_default().to_owned(),
                                    cs["valueRedacted"] == true,
                                ),
                            );
                        }
                    }
                }
                _ => {}
            }
        }
    };
    visit_servers(
        McpSecretOwner::Environment,
        settings["mcpServers"].as_object(),
    );
    if let Some(projects) = settings["projectSettingsOverrides"].as_object() {
        for (project_id, overrides) in projects {
            visit_servers(
                McpSecretOwner::Project(project_id.clone()),
                overrides.get("mcpServers").and_then(Value::as_object),
            );
        }
    }
}

/// Plans secret-store changes from `current` to `next`, and returns the redacted settings to write
/// to disk (matching `planMcpServerSecrets`).
pub(crate) fn plan_mcp_server_secrets(
    current: &Value,
    next: &Value,
) -> (Value, Vec<McpSecretChange>) {
    let mut stored = HashMap::new();
    collect_stored_mcp_secrets(current, &mut stored);
    let mut changes = Vec::new();
    let mut kept = HashSet::new();

    let mut plan_var = |owner: &McpSecretOwner,
                        server: &str,
                        kind: &str,
                        var_name: &str,
                        var: &Value,
                        is_oauth: bool|
     -> Value {
        let secret_name = mcp_server_secret_name(owner, server, kind, var_name);
        let sensitive = var["sensitive"] == true;
        let value = var["value"].as_str().unwrap_or_default();
        let value_redacted = var["valueRedacted"] == true;
        let stored_as = var.get("storedAs");
        let make_plain = |val: &str, red: bool| {
            let mut obj = Map::new();
            if !is_oauth {
                obj.insert("name".into(), json!(var_name));
            }
            obj.insert("value".into(), json!(val));
            obj.insert("sensitive".into(), json!(sensitive));
            if red {
                obj.insert("valueRedacted".into(), json!(true));
            }
            Value::Object(obj)
        };
        if !sensitive {
            return make_plain(value, false);
        }
        if !value.is_empty() {
            kept.insert(secret_name.clone());
            changes.push(McpSecretChange::Write {
                secret_name,
                value: value.to_owned(),
            });
            return make_plain("", true);
        }
        if !value_redacted {
            return make_plain("", false);
        }
        let from = match stored_as.and_then(Value::as_object) {
            Some(sa) => {
                let prev_server = sa.get("server").and_then(Value::as_str).unwrap_or(server);
                let prev_var = if is_oauth {
                    "clientSecret"
                } else {
                    sa.get("variable")
                        .and_then(Value::as_str)
                        .unwrap_or(var_name)
                };
                mcp_server_secret_name(owner, prev_server, kind, prev_var)
            }
            None => secret_name.clone(),
        };
        let Some((prev_val, prev_redacted)) = stored.get(&from) else {
            return make_plain("", false);
        };
        kept.insert(secret_name.clone());
        if !*prev_redacted && !prev_val.is_empty() {
            changes.push(McpSecretChange::Write {
                secret_name,
                value: prev_val.clone(),
            });
        } else if from != secret_name {
            changes.push(McpSecretChange::Copy { secret_name, from });
        }
        make_plain("", true)
    };

    let mut plan_servers = |owner: McpSecretOwner, map: &mut Map<String, Value>| {
        for (server, entry) in map.iter_mut() {
            let Some(transport) = entry.get_mut("transport") else {
                continue;
            };
            match transport["type"].as_str() {
                Some("stdio") => {
                    if let Some(env) = transport.get_mut("env").and_then(Value::as_array_mut) {
                        for var in env.iter_mut() {
                            if let Some(name) = var["name"].as_str().map(str::to_owned) {
                                *var = plan_var(&owner, server, "env", &name, var, false);
                            }
                        }
                    }
                }
                Some("http") => {
                    if let Some(headers) =
                        transport.get_mut("headers").and_then(Value::as_array_mut)
                    {
                        for var in headers.iter_mut() {
                            if let Some(name) = var["name"].as_str().map(str::to_owned) {
                                *var = plan_var(&owner, server, "header", &name, var, false);
                            }
                        }
                    }
                    if let Some(cs) = transport
                        .get_mut("oauth")
                        .and_then(|o| o.get_mut("clientSecret"))
                    {
                        *cs = plan_var(&owner, server, "oauth", "clientSecret", cs, true);
                    }
                }
                _ => {}
            }
        }
    };

    let mut disk = next.clone();
    if let Some(map) = disk.get_mut("mcpServers").and_then(Value::as_object_mut) {
        plan_servers(McpSecretOwner::Environment, map);
    }
    if let Some(projects) = disk
        .get_mut("projectSettingsOverrides")
        .and_then(Value::as_object_mut)
    {
        for (project_id, overrides) in projects.iter_mut() {
            if let Some(map) = overrides
                .get_mut("mcpServers")
                .and_then(Value::as_object_mut)
            {
                plan_servers(McpSecretOwner::Project(project_id.clone()), map);
            }
        }
    }
    for secret_name in stored.keys() {
        if !kept.contains(secret_name) {
            changes.push(McpSecretChange::Remove {
                secret_name: secret_name.clone(),
            });
        }
    }
    (disk, changes)
}

/// Fills stored MCP server secret values back in from `read_secret` (matching `materializeMcpServerSecrets`).
pub(crate) fn materialize_mcp_server_secrets(
    settings: &Value,
    read_secret: &dyn Fn(&str) -> Option<String>,
) -> Value {
    let mut next = settings.clone();
    let mat_var =
        |owner: &McpSecretOwner, server: &str, kind: &str, var_name: &str, var: &mut Value| {
            if var["sensitive"] == true
                && var["valueRedacted"] == true
                && var["value"].as_str().unwrap_or_default().is_empty()
            {
                let secret_name = mcp_server_secret_name(owner, server, kind, var_name);
                if let Some(value) = read_secret(&secret_name) {
                    var["value"] = json!(value);
                }
            }
        };
    let mat_servers = |owner: McpSecretOwner, map: &mut Map<String, Value>| {
        for (server, entry) in map.iter_mut() {
            let Some(transport) = entry.get_mut("transport") else {
                continue;
            };
            match transport["type"].as_str() {
                Some("stdio") => {
                    if let Some(env) = transport.get_mut("env").and_then(Value::as_array_mut) {
                        for var in env.iter_mut() {
                            if let Some(name) = var["name"].as_str().map(str::to_owned) {
                                mat_var(&owner, server, "env", &name, var);
                            }
                        }
                    }
                }
                Some("http") => {
                    if let Some(headers) =
                        transport.get_mut("headers").and_then(Value::as_array_mut)
                    {
                        for var in headers.iter_mut() {
                            if let Some(name) = var["name"].as_str().map(str::to_owned) {
                                mat_var(&owner, server, "header", &name, var);
                            }
                        }
                    }
                    if let Some(cs) = transport
                        .get_mut("oauth")
                        .and_then(|o| o.get_mut("clientSecret"))
                    {
                        mat_var(&owner, server, "oauth", "clientSecret", cs);
                    }
                }
                _ => {}
            }
        }
    };
    if let Some(map) = next.get_mut("mcpServers").and_then(Value::as_object_mut) {
        mat_servers(McpSecretOwner::Environment, map);
    }
    if let Some(projects) = next
        .get_mut("projectSettingsOverrides")
        .and_then(Value::as_object_mut)
    {
        for (project_id, overrides) in projects.iter_mut() {
            if let Some(map) = overrides
                .get_mut("mcpServers")
                .and_then(Value::as_object_mut)
            {
                mat_servers(McpSecretOwner::Project(project_id.clone()), map);
            }
        }
    }
    next
}

// ── AgentMcpServers: Read-only parser for agents' own configs ───────

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FoundMcpServer {
    pub name: String,
    pub transport: Option<Value>,
    pub unsupported: Option<&'static str>,
    pub values_to_enter: Vec<String>,
    pub dropped: Vec<String>,
    pub disabled: bool,
    pub project: Option<String>,
}

/// Strips JSONC comments (`//`, `/* */`) and trailing commas outside string literals.
pub(crate) fn strip_jsonc(input: &str) -> String {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut no_comments = Vec::with_capacity(len);
    let mut i = 0;
    let mut in_string = false;
    while i < len {
        let b = bytes[i];
        if in_string {
            no_comments.push(b);
            if b == b'\\' && i + 1 < len {
                i += 1;
                no_comments.push(bytes[i]);
            } else if b == b'"' {
                in_string = false;
            }
            i += 1;
            continue;
        }
        if b == b'"' {
            in_string = true;
            no_comments.push(b);
            i += 1;
        } else if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
        } else if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(len);
        } else {
            no_comments.push(b);
            i += 1;
        }
    }
    // Strip trailing commas before `}` or `]`.
    let mut out = Vec::with_capacity(no_comments.len());
    let len = no_comments.len();
    let mut i = 0;
    in_string = false;
    while i < len {
        let b = no_comments[i];
        if in_string {
            out.push(b);
            if b == b'\\' && i + 1 < len {
                i += 1;
                out.push(no_comments[i]);
            } else if b == b'"' {
                in_string = false;
            }
            i += 1;
            continue;
        }
        if b == b'"' {
            in_string = true;
            out.push(b);
            i += 1;
            continue;
        }
        if b == b',' {
            let mut j = i + 1;
            while j < len && matches!(no_comments[j], b' ' | b'\t' | b'\r' | b'\n') {
                j += 1;
            }
            if j < len && matches!(no_comments[j], b'}' | b']') {
                i += 1;
                continue;
            }
        }
        out.push(b);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn sanitize_agent_variables(
    record: Option<&Value>,
    values_to_enter: &mut Vec<String>,
    header: bool,
) -> Vec<Value> {
    let Some(map) = record.and_then(Value::as_object) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (name, value) in map {
        let trimmed = crate::settings::schema::trim(name);
        if trimmed.is_empty() {
            continue;
        }
        let Some(val) = value.as_str() else {
            continue;
        };
        if PLAIN_AGENT_REFERENCE_RE.is_match(val) {
            out.push(json!({ "name": trimmed, "value": val, "sensitive": false }));
        } else {
            if header {
                values_to_enter.push(format!("{trimmed} header"));
            } else {
                values_to_enter.push(trimmed.to_owned());
            }
            out.push(json!({ "name": trimmed, "value": "", "sensitive": true }));
        }
    }
    out
}

const JSON_ENTRY_KEYS: &[&str] = &[
    "type",
    "command",
    "args",
    "env",
    "url",
    "serverUrl",
    "httpUrl",
    "headers",
    "disabled",
    "enabled",
];

fn parse_json_entry(name: &str, entry: &Value, project: Option<&str>) -> Option<FoundMcpServer> {
    let obj = entry.as_object()?;
    let mut values_to_enter = Vec::new();
    let dropped: Vec<String> = obj
        .keys()
        .filter(|k| !JSON_ENTRY_KEYS.contains(&k.as_str()))
        .cloned()
        .collect();
    let disabled = obj.get("disabled") == Some(&Value::Bool(true))
        || obj.get("enabled") == Some(&Value::Bool(false));
    if let Some(command) = obj
        .get("command")
        .and_then(Value::as_str)
        .map(crate::settings::schema::trim)
        .filter(|s| !s.is_empty())
    {
        let args: Vec<Value> = obj
            .get("args")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|a| a.is_string())
            .cloned()
            .collect();
        let env = sanitize_agent_variables(obj.get("env"), &mut values_to_enter, false);
        return Some(FoundMcpServer {
            name: name.to_owned(),
            transport: Some(json!({
                "type": "stdio",
                "command": command,
                "args": args,
                "env": env,
            })),
            unsupported: None,
            values_to_enter,
            dropped,
            disabled,
            project: project.map(str::to_owned),
        });
    }
    let url = obj
        .get("url")
        .or_else(|| obj.get("serverUrl"))
        .or_else(|| obj.get("httpUrl"))
        .and_then(Value::as_str)
        .map(crate::settings::schema::trim)
        .filter(|s| !s.is_empty())?;
    if obj.get("type").and_then(Value::as_str) == Some("sse") {
        return Some(FoundMcpServer {
            name: name.to_owned(),
            transport: None,
            unsupported: Some("sse"),
            values_to_enter,
            dropped,
            disabled,
            project: project.map(str::to_owned),
        });
    }
    let headers = sanitize_agent_variables(obj.get("headers"), &mut values_to_enter, true);
    Some(FoundMcpServer {
        name: name.to_owned(),
        transport: Some(json!({
            "type": "http",
            "url": url,
            "headers": headers,
        })),
        unsupported: None,
        values_to_enter,
        dropped,
        disabled,
        project: project.map(str::to_owned),
    })
}

fn parse_json_servers(servers: Option<&Value>, project: Option<&str>) -> Vec<FoundMcpServer> {
    let Some(map) = servers.and_then(Value::as_object) else {
        return Vec::new();
    };
    map.iter()
        .filter_map(|(name, entry)| parse_json_entry(name, entry, project))
        .collect()
}

/// Parses a JSON/JSONC file with a top-level `mcpServers` map.
pub(crate) fn parse_mcp_servers_json(text: &str) -> Vec<FoundMcpServer> {
    let cleaned = strip_jsonc(text);
    let Ok(file) = serde_json::from_str::<Value>(&cleaned) else {
        return Vec::new();
    };
    parse_json_servers(file.get("mcpServers"), None)
}

/// Parses Claude's `.claude.json`: user servers, then each project's own.
pub(crate) fn parse_claude_json(text: &str) -> Vec<FoundMcpServer> {
    let cleaned = strip_jsonc(text);
    let Ok(file) = serde_json::from_str::<Value>(&cleaned) else {
        return Vec::new();
    };
    let mut out = parse_json_servers(file.get("mcpServers"), None);
    if let Some(projects) = file.get("projects").and_then(Value::as_object) {
        for (folder, project) in projects {
            out.extend(parse_json_servers(
                project.get("mcpServers"),
                Some(folder.as_str()),
            ));
        }
    }
    out
}

const CODEX_ENTRY_KEYS: &[&str] = &[
    "command",
    "args",
    "env",
    "env_vars",
    "url",
    "bearer_token_env_var",
    "http_headers",
    "env_http_headers",
    "enabled",
];

fn first_by_name(entries: Vec<Value>, case_insensitive: bool) -> Vec<Value> {
    let mut seen = HashSet::new();
    entries
        .into_iter()
        .filter(|entry| {
            let Some(name) = entry["name"].as_str() else {
                return false;
            };
            let key = if case_insensitive {
                name.to_lowercase()
            } else {
                name.to_owned()
            };
            seen.insert(key)
        })
        .collect()
}

/// Lightweight TOML parser covering the subset Codex's `config.toml` uses
/// (tables, dotted/quoted keys, strings, booleans, numbers, arrays, inline tables).
fn parse_toml_to_json(text: &str) -> Option<Value> {
    struct Parser<'a> {
        src: &'a [u8],
        pos: usize,
    }
    impl<'a> Parser<'a> {
        fn skip_ws(&mut self) {
            while self.pos < self.src.len() && matches!(self.src[self.pos], b' ' | b'\t') {
                self.pos += 1;
            }
        }
        fn skip_ws_and_comments(&mut self) {
            loop {
                while self.pos < self.src.len()
                    && matches!(self.src[self.pos], b' ' | b'\t' | b'\r' | b'\n')
                {
                    self.pos += 1;
                }
                if self.pos < self.src.len() && self.src[self.pos] == b'#' {
                    while self.pos < self.src.len() && self.src[self.pos] != b'\n' {
                        self.pos += 1;
                    }
                    continue;
                }
                break;
            }
        }
        fn skip_line_rest(&mut self) {
            while self.pos < self.src.len() && self.src[self.pos] != b'\n' {
                self.pos += 1;
            }
            if self.pos < self.src.len() {
                self.pos += 1;
            }
        }
        fn peek(&self) -> Option<u8> {
            self.src.get(self.pos).copied()
        }
        fn parse_basic_string(&mut self) -> Option<String> {
            if self.peek() != Some(b'"') {
                return None;
            }
            // Multiline """..."""
            if self.src[self.pos..].starts_with(b"\"\"\"") {
                self.pos += 3;
                if self.peek() == Some(b'\r') {
                    self.pos += 1;
                }
                if self.peek() == Some(b'\n') {
                    self.pos += 1;
                }
                let mut out = String::new();
                while self.pos < self.src.len() {
                    if self.src[self.pos..].starts_with(b"\"\"\"") {
                        self.pos += 3;
                        return Some(out);
                    }
                    let c = self.next_escaped_char()?;
                    out.push(c);
                }
                return None;
            }
            self.pos += 1;
            let mut out = String::new();
            while self.pos < self.src.len() {
                let b = self.src[self.pos];
                if b == b'"' {
                    self.pos += 1;
                    return Some(out);
                }
                if b == b'\n' {
                    return None;
                }
                let c = self.next_escaped_char()?;
                out.push(c);
            }
            None
        }
        fn next_escaped_char(&mut self) -> Option<char> {
            let b = self.src[self.pos];
            if b != b'\\' {
                let rest = std::str::from_utf8(&self.src[self.pos..]).ok()?;
                let ch = rest.chars().next()?;
                self.pos += ch.len_utf8();
                return Some(ch);
            }
            self.pos += 1;
            let esc = *self.src.get(self.pos)?;
            self.pos += 1;
            match esc {
                b'b' => Some('\u{0008}'),
                b't' => Some('\t'),
                b'n' => Some('\n'),
                b'f' => Some('\u{000c}'),
                b'r' => Some('\r'),
                b'"' => Some('"'),
                b'\\' => Some('\\'),
                b'u' => {
                    let hex = std::str::from_utf8(self.src.get(self.pos..self.pos + 4)?).ok()?;
                    self.pos += 4;
                    u32::from_str_radix(hex, 16).ok().and_then(char::from_u32)
                }
                b'U' => {
                    let hex = std::str::from_utf8(self.src.get(self.pos..self.pos + 8)?).ok()?;
                    self.pos += 8;
                    u32::from_str_radix(hex, 16).ok().and_then(char::from_u32)
                }
                other => Some(other as char),
            }
        }
        fn parse_literal_string(&mut self) -> Option<String> {
            if self.peek() != Some(b'\'') {
                return None;
            }
            if self.src[self.pos..].starts_with(b"'''") {
                self.pos += 3;
                if self.peek() == Some(b'\r') {
                    self.pos += 1;
                }
                if self.peek() == Some(b'\n') {
                    self.pos += 1;
                }
                let start = self.pos;
                while self.pos + 3 <= self.src.len() {
                    if &self.src[self.pos..self.pos + 3] == b"'''" {
                        let s = std::str::from_utf8(&self.src[start..self.pos])
                            .ok()?
                            .to_owned();
                        self.pos += 3;
                        return Some(s);
                    }
                    self.pos += 1;
                }
                return None;
            }
            self.pos += 1;
            let start = self.pos;
            while self.pos < self.src.len() {
                if self.src[self.pos] == b'\'' {
                    let s = std::str::from_utf8(&self.src[start..self.pos])
                        .ok()?
                        .to_owned();
                    self.pos += 1;
                    return Some(s);
                }
                if self.src[self.pos] == b'\n' {
                    return None;
                }
                self.pos += 1;
            }
            None
        }
        fn parse_key_part(&mut self) -> Option<String> {
            self.skip_ws();
            match self.peek()? {
                b'"' => self.parse_basic_string(),
                b'\'' => self.parse_literal_string(),
                _ => {
                    let start = self.pos;
                    while self.pos < self.src.len() {
                        let b = self.src[self.pos];
                        if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
                            self.pos += 1;
                        } else {
                            break;
                        }
                    }
                    if self.pos == start {
                        None
                    } else {
                        std::str::from_utf8(&self.src[start..self.pos])
                            .ok()
                            .map(str::to_owned)
                    }
                }
            }
        }
        fn parse_key_path(&mut self) -> Option<Vec<String>> {
            let mut parts = vec![self.parse_key_part()?];
            loop {
                self.skip_ws();
                if self.peek() == Some(b'.') {
                    self.pos += 1;
                    parts.push(self.parse_key_part()?);
                } else {
                    break;
                }
            }
            Some(parts)
        }
        fn parse_value(&mut self) -> Option<Value> {
            self.skip_ws();
            match self.peek()? {
                b'"' => self.parse_basic_string().map(Value::String),
                b'\'' => self.parse_literal_string().map(Value::String),
                b'[' => {
                    self.pos += 1;
                    let mut items = Vec::new();
                    loop {
                        self.skip_ws_and_comments();
                        if self.peek() == Some(b']') {
                            self.pos += 1;
                            return Some(Value::Array(items));
                        }
                        items.push(self.parse_value()?);
                        self.skip_ws_and_comments();
                        if self.peek() == Some(b',') {
                            self.pos += 1;
                        } else if self.peek() == Some(b']') {
                            self.pos += 1;
                            return Some(Value::Array(items));
                        } else {
                            return None;
                        }
                    }
                }
                b'{' => {
                    self.pos += 1;
                    let mut obj = Map::new();
                    loop {
                        self.skip_ws();
                        if self.peek() == Some(b'}') {
                            self.pos += 1;
                            return Some(Value::Object(obj));
                        }
                        let path = self.parse_key_path()?;
                        self.skip_ws();
                        if self.peek() != Some(b'=') {
                            return None;
                        }
                        self.pos += 1;
                        let val = self.parse_value()?;
                        insert_path(&mut obj, &path, val);
                        self.skip_ws();
                        if self.peek() == Some(b',') {
                            self.pos += 1;
                        } else if self.peek() == Some(b'}') {
                            self.pos += 1;
                            return Some(Value::Object(obj));
                        } else {
                            return None;
                        }
                    }
                }
                _ => {
                    let start = self.pos;
                    while self.pos < self.src.len()
                        && !matches!(
                            self.src[self.pos],
                            b' ' | b'\t' | b'\r' | b'\n' | b'#' | b',' | b']' | b'}'
                        )
                    {
                        self.pos += 1;
                    }
                    let token = std::str::from_utf8(&self.src[start..self.pos]).ok()?;
                    match token {
                        "true" => Some(Value::Bool(true)),
                        "false" => Some(Value::Bool(false)),
                        _ => {
                            let clean = token.replace('_', "");
                            if let Ok(n) = clean.parse::<i64>() {
                                Some(json!(n))
                            } else if let Ok(f) = clean.parse::<f64>() {
                                Some(json!(f))
                            } else {
                                Some(Value::String(token.to_owned()))
                            }
                        }
                    }
                }
            }
        }
    }
    fn insert_path(root: &mut Map<String, Value>, path: &[String], value: Value) {
        if path.is_empty() {
            return;
        }
        if path.len() == 1 {
            root.insert(path[0].clone(), value);
            return;
        }
        let entry = root
            .entry(path[0].clone())
            .or_insert_with(|| Value::Object(Map::new()));
        if !entry.is_object() {
            *entry = Value::Object(Map::new());
        }
        insert_path(entry.as_object_mut().unwrap(), &path[1..], value);
    }
    fn ensure_table<'a>(
        root: &'a mut Map<String, Value>,
        path: &[String],
    ) -> &'a mut Map<String, Value> {
        let mut current = root;
        for part in path {
            let entry = current
                .entry(part.clone())
                .or_insert_with(|| Value::Object(Map::new()));
            if !entry.is_object() {
                *entry = Value::Object(Map::new());
            }
            current = entry.as_object_mut().unwrap();
        }
        current
    }

    let mut parser = Parser {
        src: text.as_bytes(),
        pos: 0,
    };
    let mut root = Map::new();
    let mut current_table: Vec<String> = Vec::new();
    let mut in_array_table = false;
    loop {
        parser.skip_ws_and_comments();
        let Some(b) = parser.peek() else {
            break;
        };
        if b == b'[' {
            parser.pos += 1;
            if parser.peek() == Some(b'[') {
                // Array of tables `[[...]]` — skip its entries as Codex mcp_servers never uses them.
                in_array_table = true;
                parser.skip_line_rest();
                continue;
            }
            in_array_table = false;
            let path = parser.parse_key_path()?;
            parser.skip_ws();
            if parser.peek() != Some(b']') {
                return None;
            }
            parser.pos += 1;
            parser.skip_line_rest();
            ensure_table(&mut root, &path);
            current_table = path;
            continue;
        }
        if in_array_table {
            parser.skip_line_rest();
            continue;
        }
        let key_path = parser.parse_key_path()?;
        parser.skip_ws();
        if parser.peek() != Some(b'=') {
            return None;
        }
        parser.pos += 1;
        let value = parser.parse_value()?;
        parser.skip_line_rest();
        let table = ensure_table(&mut root, &current_table);
        insert_path(table, &key_path, value);
    }
    Some(Value::Object(root))
}

/// Codex's `config.toml` `[mcp_servers.<name>]` tables (matching `parseCodexToml`).
pub(crate) fn parse_codex_toml(text: &str) -> Vec<FoundMcpServer> {
    let Some(file) = parse_toml_to_json(text) else {
        return Vec::new();
    };
    let Some(servers) = file.get("mcp_servers").and_then(Value::as_object) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (name, entry) in servers {
        let Some(obj) = entry.as_object() else {
            continue;
        };
        let mut values_to_enter = Vec::new();
        let dropped: Vec<String> = obj
            .keys()
            .filter(|k| !CODEX_ENTRY_KEYS.contains(&k.as_str()))
            .cloned()
            .collect();
        let disabled = obj.get("enabled") == Some(&Value::Bool(false));
        let passed_through: Vec<Value> = obj
            .get("env_vars")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(crate::settings::schema::trim)
            .filter(|s| !s.is_empty())
            .map(|variable| {
                json!({
                    "name": variable,
                    "value": format!("${{{variable}:-}}"),
                    "sensitive": false,
                })
            })
            .collect();
        if let Some(command) = obj
            .get("command")
            .and_then(Value::as_str)
            .map(crate::settings::schema::trim)
            .filter(|s| !s.is_empty())
        {
            let args: Vec<Value> = obj
                .get("args")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter(|a| a.is_string())
                .cloned()
                .collect();
            let mut env = sanitize_agent_variables(obj.get("env"), &mut values_to_enter, false);
            env.extend(passed_through);
            let env = first_by_name(env, false);
            out.push(FoundMcpServer {
                name: name.clone(),
                transport: Some(json!({
                    "type": "stdio",
                    "command": command,
                    "args": args,
                    "env": env,
                })),
                unsupported: None,
                values_to_enter,
                dropped,
                disabled,
                project: None,
            });
            continue;
        }
        let Some(url) = obj
            .get("url")
            .and_then(Value::as_str)
            .map(crate::settings::schema::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let mut headers =
            sanitize_agent_variables(obj.get("http_headers"), &mut values_to_enter, true);
        if let Some(bearer) = obj
            .get("bearer_token_env_var")
            .and_then(Value::as_str)
            .map(crate::settings::schema::trim)
            .filter(|s| !s.is_empty())
        {
            headers.push(json!({
                "name": "Authorization",
                "value": format!("Bearer ${{{bearer}}}"),
                "sensitive": false,
            }));
        }
        if let Some(env_headers) = obj.get("env_http_headers").and_then(Value::as_object) {
            for (header, variable) in env_headers {
                let header = crate::settings::schema::trim(header);
                let var_name = variable
                    .as_str()
                    .map(crate::settings::schema::trim)
                    .unwrap_or_default();
                if !header.is_empty() && !var_name.is_empty() {
                    headers.push(json!({
                        "name": header,
                        "value": format!("${{{var_name}:-}}"),
                        "sensitive": false,
                    }));
                }
            }
        }
        let headers = first_by_name(headers, true);
        out.push(FoundMcpServer {
            name: name.clone(),
            transport: Some(json!({
                "type": "http",
                "url": url,
                "headers": headers,
            })),
            unsupported: None,
            values_to_enter,
            dropped,
            disabled,
            project: None,
        });
    }
    out
}

/// Two files name the same server when everything T3 would save matches.
pub(crate) fn same_server_key(server: &FoundMcpServer) -> String {
    let Some(transport) = &server.transport else {
        return format!(
            "{}\n{}",
            server.name,
            server.unsupported.unwrap_or_default()
        );
    };
    let mut parts: Vec<String> = vec![
        server.name.clone(),
        transport["type"].as_str().unwrap_or_default().to_owned(),
    ];
    let values = if transport["type"] == "stdio" {
        parts.push(transport["command"].as_str().unwrap_or_default().to_owned());
        for arg in transport["args"].as_array().into_iter().flatten() {
            parts.push(arg.as_str().unwrap_or_default().to_owned());
        }
        &transport["env"]
    } else {
        parts.push(transport["url"].as_str().unwrap_or_default().to_owned());
        &transport["headers"]
    };
    for var in values.as_array().into_iter().flatten() {
        parts.push(var["name"].as_str().unwrap_or_default().to_owned());
        parts.push(var["value"].as_str().unwrap_or_default().to_owned());
    }
    parts
        .into_iter()
        .map(|text| format!("{}:{text}", text.len()))
        .collect::<String>()
}

// ── Favicon & Redirect Policy (matching McpServerIcons.ts) ──────────

const TWO_LABEL_PUBLIC_SUFFIXES: &[&str] = &[
    "co.uk", "org.uk", "ac.uk", "gov.uk", "com.au", "net.au", "org.au", "co.jp", "ne.jp", "or.jp",
    "co.nz", "co.za", "com.br", "com.cn", "com.hk", "com.mx", "com.sg", "com.tw", "co.in", "co.kr",
    "co.il", "com.tr", "com.ar", "com.ua", "com.pl",
];

fn registrable_domain(hostname: &str) -> Option<String> {
    let host = hostname.trim_end_matches('.').to_lowercase();
    if host.is_empty()
        || host == "localhost"
        || host.ends_with(".localhost")
        || host.parse::<std::net::IpAddr>().is_ok()
        || host.starts_with('[')
    {
        return None;
    }
    let labels: Vec<&str> = host.split('.').collect();
    if labels.len() < 2 {
        return None;
    }
    let last_two = format!("{}.{}", labels[labels.len() - 2], labels[labels.len() - 1]);
    if TWO_LABEL_PUBLIC_SUFFIXES.contains(&last_two.as_str()) {
        if labels.len() < 3 {
            return None;
        }
        Some(format!("{}.{last_two}", labels[labels.len() - 3]))
    } else {
        Some(last_two)
    }
}

/// The server's own address, port included, then its registrable domain on the default port.
pub(crate) fn favicon_candidates(url: &Url) -> Vec<String> {
    let scheme = url.scheme();
    let host_port = match url.port() {
        Some(port) => format!("{}:{port}", url.host_str().unwrap_or_default()),
        None => url.host_str().unwrap_or_default().to_owned(),
    };
    let own = format!("{scheme}://{host_port}/favicon.ico");
    let fallback = url
        .host_str()
        .and_then(registrable_domain)
        .map(|domain| format!("{scheme}://{domain}/favicon.ico"));
    match fallback {
        Some(fb) if fb != own => vec![own, fb],
        _ => vec![own],
    }
}

fn has_userinfo(url: &Url) -> bool {
    !url.username().is_empty() || url.password().is_some()
}

/// Redirects are allowed only within the same origin and without embedded userinfo.
pub(crate) fn redirect_allowed(from: &Url, to: &Url) -> bool {
    !has_userinfo(to) && to.origin() == from.origin()
}

// ── Pure OAuth Policy & Discovery Helpers (matching McpClientOAuth.ts) ──

pub(crate) fn same_identifier(left: &str, right: &str) -> bool {
    left.trim_end_matches('/') == right.trim_end_matches('/')
}

/// A pasted callback address may lack its scheme.
pub(crate) fn parse_pasted(text: &str) -> Option<Url> {
    let trimmed = text.trim();
    Url::parse(trimmed)
        .ok()
        .or_else(|| Url::parse(&format!("http://{trimmed}")).ok())
}

pub(crate) fn oauth_secret_key(server_name: &str, url: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(format!("{server_name}\u{0}{url}").as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("mcp-client-oauth-{}", &digest[..32])
}

fn configured_oauth(transport: &Value) -> Option<&Value> {
    (transport["type"] == "http")
        .then(|| transport.get("oauth").filter(|v| v.is_object()))
        .flatten()
}

fn configured_secret(transport: &Value) -> Option<&str> {
    configured_oauth(transport)?
        .get("clientSecret")?
        .get("value")?
        .as_str()
        .filter(|s| !s.is_empty())
}

pub(crate) fn configured_issuer_allowed(transport: &Value, issuer: &str) -> bool {
    if let Some(pinned) = configured_oauth(transport)
        .and_then(|o| o.get("issuer"))
        .and_then(Value::as_str)
    {
        return same_identifier(pinned, issuer);
    }
    if configured_secret(transport).is_none() || transport["type"] != "http" {
        return true;
    }
    let Some(issuer_url) = Url::parse(issuer).ok() else {
        return false;
    };
    let Some(server_url) = transport["url"].as_str().and_then(|u| Url::parse(u).ok()) else {
        return false;
    };
    issuer_url.origin() == server_url.origin()
}

pub(crate) fn token_endpoint_trusted(transport: &Value, issuer: &str, endpoint: &str) -> bool {
    if let Some(pinned) = configured_oauth(transport)
        .and_then(|o| o.get("tokenEndpoint"))
        .and_then(Value::as_str)
    {
        return Url::parse(pinned)
            .ok()
            .is_some_and(|u| u.as_str() == endpoint);
    }
    if configured_secret(transport).is_none() {
        return true;
    }
    let (Ok(ep), Ok(iss)) = (Url::parse(endpoint), Url::parse(issuer)) else {
        return false;
    };
    ep.origin() == iss.origin()
}

#[derive(Clone, Debug)]
pub(crate) struct Discovery {
    pub issuer: String,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    pub registration_endpoint: Option<String>,
    pub scopes: Vec<String>,
    pub basic_auth_only: bool,
}

pub(crate) fn discovery_from(
    issuer: &str,
    protected_resource: Option<&Value>,
    auth_server: Option<&Value>,
) -> Option<Discovery> {
    let auth = auth_server?.as_object()?;
    let named = auth.get("issuer").and_then(Value::as_str)?;
    if !same_identifier(named, issuer) {
        return None;
    }
    let endpoint = |key: &str| -> Option<String> {
        let text = auth.get(key)?.as_str()?;
        parse_credential_destination(text).map(|u| u.to_string())
    };
    let authorization_endpoint = endpoint("authorization_endpoint")?;
    let token_endpoint = endpoint("token_endpoint")?;
    let registration_endpoint = endpoint("registration_endpoint");
    let scopes: Vec<String> = protected_resource
        .and_then(|pr| pr.get("scopes_supported"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|s| s.as_str().map(str::to_owned))
        .collect();
    let methods = auth.get("token_endpoint_auth_methods_supported");
    let basic_auth_only = match methods {
        None | Some(Value::Null) => true,
        Some(Value::Array(arr)) => {
            arr.iter().any(|m| m == "client_secret_basic")
                && !arr.iter().any(|m| m == "client_secret_post")
        }
        _ => false,
    };
    Some(Discovery {
        issuer: issuer.to_owned(),
        authorization_endpoint,
        token_endpoint,
        registration_endpoint,
        scopes,
        basic_auth_only,
    })
}

pub(crate) fn unavailable_reason(
    gateway_enabled: bool,
    switched_on: bool,
    transport: &Value,
) -> Option<&'static str> {
    if transport["type"] != "http" {
        return Some("runs-locally");
    }
    if !switched_on {
        return Some("turned-off");
    }
    let url = transport["url"].as_str().unwrap_or_default();
    if parse_credential_destination(url).is_none() {
        return Some("insecure-address");
    }
    if gateway_enabled {
        None
    } else {
        Some("labs-off")
    }
}

pub(crate) const SESSION_ENDED_DETAIL: &str =
    "The agent session has ended. Send a message, then sign in again.";
pub(crate) const UNSUPPORTED_AGENT_SIGN_IN_DETAIL: &str =
    "This agent can't sign MCP servers in from T3 Code.";

pub(crate) fn provider_mcp_sign_in_fail(
    server: &str,
    detail: impl Into<String>,
) -> crate::rpc_protocol::Reply {
    crate::rpc_protocol::Reply::Failure(json!({
        "_tag": "Fail",
        "error": {
            "_tag": "ProviderMcpSignInError",
            "server": server,
            "detail": detail.into(),
        }
    }))
}

#[cfg_attr(not(feature = "native"), allow(dead_code))]
pub(crate) fn gateway_still_allows(
    gateway_enabled: bool,
    server_entry: &Value,
    lookup: &dyn Fn(&str) -> Option<String>,
    expected_transport: Option<&Value>,
) -> Option<Value> {
    let switched_on = server_entry
        .get("enabled")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if !switched_on {
        return None;
    }
    let transport = server_entry.get("transport")?;
    let expanded = expand_server_environment_references(transport, lookup)?;
    if unavailable_reason(gateway_enabled, switched_on, &expanded).is_some() {
        return None;
    }
    if let Some(expected) = expected_transport {
        if !same_gateway_transport(&expanded, expected) {
            return None;
        }
    }
    Some(expanded)
}

#[cfg_attr(not(feature = "native"), allow(dead_code))]
fn same_gateway_transport(left: &Value, right: &Value) -> bool {
    let left_url = left["url"].as_str().and_then(parse_credential_destination);
    let right_url = right["url"].as_str().and_then(parse_credential_destination);
    match (left_url, right_url) {
        (Some(a), Some(b)) if a.as_str() == b.as_str() => {}
        _ => return false,
    }
    left.get("headers") == right.get("headers") && left.get("oauth") == right.get("oauth")
}

pub(crate) fn thread_session_is_live(
    store: &crate::Store,
    thread_id: &str,
    provider_thread_id: &str,
) -> bool {
    let Some(thread) = store
        .threads
        .get(thread_id)
        .filter(|t| t.stored_row()["deletedAt"].is_null())
    else {
        return false;
    };
    let projection = thread.projection();
    projection_session_is_live(&projection, thread_id, provider_thread_id)
}

fn projection_session_is_live(
    projection: &Value,
    thread_id: &str,
    provider_thread_id: &str,
) -> bool {
    let Some(provider_thread) = projection["providerThreads"]
        .as_array()
        .and_then(|entries| {
            entries.iter().find(|entry| {
                entry["id"].as_str() == Some(provider_thread_id)
                    && entry["appThreadId"]
                        .as_str()
                        .is_none_or(|app| app == thread_id)
            })
        })
    else {
        return false;
    };
    if matches!(
        provider_thread["status"].as_str(),
        Some("stopped" | "error")
    ) {
        return false;
    }
    let Some(session_id) = provider_thread["providerSessionId"].as_str() else {
        return false;
    };
    projection["providerSessions"]
        .as_array()
        .and_then(|sessions| {
            sessions
                .iter()
                .find(|s| s["id"].as_str() == Some(session_id))
        })
        .is_some_and(|session| {
            matches!(
                session["status"].as_str(),
                Some("ready" | "running" | "starting")
            )
        })
}

#[cfg_attr(not(feature = "native"), allow(dead_code))]
fn projection_has_unfinished_work(projection: &Value) -> bool {
    let unfinished_run = projection["runs"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|run| {
            !matches!(
                run["status"].as_str(),
                Some("completed" | "failed" | "cancelled" | "interrupted" | "rolled_back")
            )
        });
    let pending_request = projection["runtimeRequests"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|request| request["status"] == "pending");
    unfinished_run || pending_request
}

// ── Native Service Implementation (OAuth, Icons, Gateway & 7 RPCs) ──

#[cfg(feature = "native")]
mod native {
    use super::*;
    use rand::Rng;
    use serde::{Deserialize, Serialize};

    const REFRESH_MARGIN_MS: i64 = 5 * 60_000;
    const PENDING_TTL_MS: i64 = 10 * 60_000;
    const DISCOVERY_TTL_MS: i64 = 10 * 60_000;
    const MAX_RESPONSE_BYTES: usize = 256 * 1024;
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
    const GATEWAY_STATUS_WAIT: Duration = Duration::from_secs(10);

    const MAX_ICON_BYTES: usize = 24 * 1024;
    const MAX_REDIRECTS: usize = 2;
    const LOOKUP_TIMEOUT: Duration = Duration::from_secs(4);
    const FOUND_TTL_MS: i64 = 6 * 60 * 60_000;
    const MISSING_TTL_MS: i64 = 10 * 60_000;

    const OAUTH_ERROR_CODES: &[&str] = &[
        "invalid_request",
        "invalid_client",
        "invalid_grant",
        "unauthorized_client",
        "unsupported_grant_type",
        "invalid_scope",
        "access_denied",
        "server_error",
        "temporarily_unavailable",
    ];

    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct StoredToken {
        access_token: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refresh_token: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expires_at: Option<i64>,
        token_endpoint: String,
        client_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        issued_client_secret: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        configured_client: Option<bool>,
        issuer: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        basic_auth: Option<bool>,
        resource: String,
        url: String,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct ThreadSignInKey {
        thread_id: String,
        provider_thread_id: String,
        server: String,
    }

    /// Attempts are keyed by the surface that started them, not by the grant
    /// they will write: a start in Settings or another thread must not replace
    /// a valid pending callback for the same grant.
    fn settings_attempt_key(server: &str) -> String {
        format!("settings\u{0}{server}")
    }

    fn thread_attempt_key(owner: &ThreadSignInKey) -> String {
        format!(
            "thread\u{0}{}\u{0}{}\u{0}{}",
            owner.thread_id, owner.provider_thread_id, owner.server
        )
    }

    fn attempt_key(server: &str, owner: Option<&ThreadSignInKey>) -> String {
        match owner {
            Some(owner) => thread_attempt_key(owner),
            None => settings_attempt_key(server),
        }
    }

    #[derive(Clone, Debug)]
    struct PendingSignIn {
        attempt_id: u64,
        /// The stored grant this attempt writes (`oauth_secret_key`).
        grant_key: String,
        server: String,
        /// The expanded transport the attempt was started for. Completion
        /// revalidates the current policy target against it.
        transport: Value,
        /// Set once a matching callback claims the attempt for exchange, so a
        /// second completion can never redeem the same callback.
        claimed: bool,
        started_at: i64,
        configured_client: bool,
        state: String,
        verifier: String,
        redirect_uri: String,
        client_id: String,
        issued_client_secret: Option<String>,
        discovery: Discovery,
        url: String,
    }

    /// The live provider session a native sign-in was started in. Completion
    /// only reaches the agent while the same live session still holds it.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct LiveSessionRef {
        driver: String,
        instance_id: String,
        provider_session_id: String,
        native_thread_id: String,
    }

    /// What the provider's native `start` gave the browser. A callback that
    /// does not match it belongs to an older attempt and must not reach the
    /// provider session.
    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    struct NativeCallbackFlow {
        state: Option<String>,
        redirect: Option<String>,
    }

    impl NativeCallbackFlow {
        fn from_authorization_url(authorization_url: &str) -> Self {
            let Some(url) = Url::parse(authorization_url).ok() else {
                return Self::default();
            };
            let param = |name: &str| {
                url.query_pairs()
                    .find(|(key, _)| key == name)
                    .map(|(_, value)| value.into_owned())
                    .filter(|value| !value.is_empty())
            };
            let redirect = param("redirect_uri")
                .and_then(|uri| Url::parse(&uri).ok())
                .map(|uri| format!("{}{}", uri.origin().ascii_serialization(), uri.path()));
            Self {
                state: param("state"),
                redirect,
            }
        }

        fn matches(&self, callback_url: &str) -> bool {
            if self.state.is_none() && self.redirect.is_none() {
                return true;
            }
            let Some(callback) = parse_pasted(callback_url) else {
                return false;
            };
            if let Some(expected) = &self.state {
                let actual = callback
                    .query_pairs()
                    .find(|(key, _)| key == "state")
                    .map(|(_, value)| value.into_owned());
                if actual.as_deref() != Some(expected.as_str()) {
                    return false;
                }
            }
            if let Some(expected) = &self.redirect {
                let actual = format!(
                    "{}{}",
                    callback.origin().ascii_serialization(),
                    callback.path()
                );
                if actual != *expected {
                    return false;
                }
            }
            true
        }
    }

    #[derive(Clone, Debug)]
    struct AgentSignIn {
        attempt_id: u64,
        server: String,
        started_at: i64,
        session: LiveSessionRef,
        flow: NativeCallbackFlow,
    }

    enum NativeSessionState {
        Live(LiveSessionRef),
        Ended,
        Unsupported,
    }

    /// The live session a native sign-in can reach, as the thread's projection
    /// reports it. Mirrors `provider_mcp_sign_in::resolve` without touching the
    /// workspace or starting anything.
    fn native_session_state(
        store: &crate::Store,
        thread_id: &str,
        provider_thread_id: &str,
    ) -> NativeSessionState {
        let Some(thread) = store
            .threads
            .get(thread_id)
            .filter(|thread| thread.stored_row()["deletedAt"].is_null())
        else {
            return NativeSessionState::Ended;
        };
        let projection = thread.projection();
        if !projection_session_is_live(&projection, thread_id, provider_thread_id) {
            return NativeSessionState::Ended;
        }
        let Some(provider_thread) = projection["providerThreads"]
            .as_array()
            .and_then(|entries| {
                entries.iter().find(|entry| {
                    entry["id"].as_str() == Some(provider_thread_id)
                        && entry["appThreadId"]
                            .as_str()
                            .is_none_or(|app| app == thread_id)
                })
            })
        else {
            return NativeSessionState::Ended;
        };
        let driver = provider_thread["driver"].as_str().unwrap_or_default();
        if !matches!(
            driver,
            crate::workspace::provider::CLAUDE_AGENT | crate::workspace::provider::CODEX
        ) {
            return NativeSessionState::Unsupported;
        }
        let Some(native_thread_id) = provider_thread["nativeThreadRef"]["nativeId"]
            .as_str()
            .filter(|native| !native.is_empty())
        else {
            return NativeSessionState::Ended;
        };
        let Some(provider_session_id) = provider_thread["providerSessionId"]
            .as_str()
            .filter(|session| !session.is_empty())
        else {
            return NativeSessionState::Ended;
        };
        NativeSessionState::Live(LiveSessionRef {
            driver: driver.to_owned(),
            instance_id: provider_thread["providerInstanceId"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            provider_session_id: provider_session_id.to_owned(),
            native_thread_id: native_thread_id.to_owned(),
        })
    }

    #[derive(Clone, Debug)]
    struct GatewayOwner {
        attempt_id: u64,
        server: String,
        grant_key: String,
        started_at: i64,
    }

    #[derive(Clone, Debug)]
    struct ClaimedSignIn {
        attempt_key: String,
        attempt: PendingSignIn,
        code: String,
        grant_key: String,
        sign_out_generation: u64,
        transport: Value,
    }

    #[derive(Clone, Debug)]
    pub(crate) struct OAuthError {
        pub server: String,
        pub detail: String,
        pub rejected: bool,
        /// The sign-in server or its token endpoint is not trusted by this
        /// server's configuration; no agent may sign it in either.
        pub untrusted: bool,
    }

    impl OAuthError {
        fn new(server: impl Into<String>, detail: impl Into<String>) -> Self {
            Self {
                server: server.into(),
                detail: detail.into(),
                rejected: false,
                untrusted: false,
            }
        }
        fn rejected(server: impl Into<String>, detail: impl Into<String>) -> Self {
            Self {
                server: server.into(),
                detail: detail.into(),
                rejected: true,
                untrusted: false,
            }
        }
        fn untrusted(server: impl Into<String>, detail: impl Into<String>) -> Self {
            Self {
                server: server.into(),
                detail: detail.into(),
                rejected: false,
                untrusted: true,
            }
        }
        pub(crate) fn to_rpc_error(&self) -> Value {
            json!({
                "_tag": "ProviderMcpSignInError",
                "server": self.server,
                "detail": self.detail,
            })
        }
    }

    fn sign_in_fail(server: &str, detail: impl Into<String>) -> Reply {
        super::provider_mcp_sign_in_fail(server, detail)
    }

    fn grant_matches(
        transport: &Value,
        configured_client: Option<bool>,
        client_id: &str,
        issuer: &str,
        token_endpoint: &str,
    ) -> bool {
        if !token_endpoint_trusted(transport, issuer, token_endpoint) {
            return false;
        }
        let configured = configured_oauth(transport);
        if configured_client != Some(true) {
            return configured.is_none();
        }
        configured
            .and_then(|o| o.get("clientId"))
            .and_then(Value::as_str)
            == Some(client_id)
            && configured_issuer_allowed(transport, issuer)
    }

    fn client_secret_of(transport: &Value, token: &StoredToken) -> Option<String> {
        if let Some(issued) = &token.issued_client_secret {
            return Some(issued.clone());
        }
        if token.configured_client == Some(true) {
            return configured_secret(transport).map(str::to_owned);
        }
        None
    }

    async fn read_sse_first_json(mut resp: reqwest::Response, max_bytes: usize) -> Option<Value> {
        let mut total = 0usize;
        let mut pending_line = Vec::<u8>::new();
        let mut event_data = Vec::<String>::new();
        let parse_event = |lines: &mut Vec<String>| -> Option<Value> {
            if lines.is_empty() {
                return None;
            }
            let joined = lines.join("\n");
            lines.clear();
            serde_json::from_str::<Value>(joined.trim()).ok()
        };
        while let Ok(Some(chunk)) = resp.chunk().await {
            total = total.saturating_add(chunk.len());
            if total > max_bytes {
                return None;
            }
            for &byte in &chunk {
                if byte == b'\n' {
                    if pending_line.last() == Some(&b'\r') {
                        pending_line.pop();
                    }
                    let line = std::str::from_utf8(&pending_line).ok()?.to_owned();
                    pending_line.clear();
                    if line.is_empty() {
                        if let Some(value) = parse_event(&mut event_data) {
                            return Some(value);
                        }
                    } else if let Some(data) = line.strip_prefix("data:") {
                        let trimmed = data.trim();
                        if event_data.is_empty() {
                            if let Ok(value) = serde_json::from_str::<Value>(trimmed) {
                                return Some(value);
                            }
                        }
                        event_data.push(trimmed.to_owned());
                    }
                } else {
                    pending_line.push(byte);
                }
            }
        }
        if !pending_line.is_empty() {
            if pending_line.last() == Some(&b'\r') {
                pending_line.pop();
            }
            if let Ok(line) = std::str::from_utf8(&pending_line) {
                if let Some(data) = line.strip_prefix("data:") {
                    event_data.push(data.trim().to_owned());
                }
            }
        }
        parse_event(&mut event_data)
    }

    fn read_regular_config_file(path: &Path) -> Option<String> {
        use std::io::Read;
        let meta = std::fs::metadata(path).ok()?;
        if !meta.is_file() || meta.len() > MAX_AGENT_CONFIG_BYTES {
            return None;
        }
        let file = std::fs::File::open(path).ok()?;
        let mut buf = Vec::new();
        file.take(MAX_AGENT_CONFIG_BYTES + 1)
            .read_to_end(&mut buf)
            .ok()?;
        if buf.len() as u64 > MAX_AGENT_CONFIG_BYTES {
            return None;
        }
        String::from_utf8(buf).ok()
    }

    fn now_ms() -> i64 {
        crate::platform::now_ms()
    }

    fn random_b64url(len: usize) -> String {
        let mut bytes = vec![0u8; len];
        rand::thread_rng().fill(&mut bytes[..]);
        URL_SAFE_NO_PAD.encode(&bytes)
    }

    async fn read_capped_bytes(response: reqwest::Response, limit: usize) -> Option<Vec<u8>> {
        let mut stream = response.bytes_stream();
        let mut buf = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.ok()?;
            if buf.len().saturating_add(chunk.len()) > limit {
                return None;
            }
            buf.extend_from_slice(&chunk);
        }
        Some(buf)
    }

    struct DiscoveryEntry {
        at: i64,
        value: Option<Discovery>,
    }

    struct IconCacheEntry {
        at: i64,
        icon: Option<String>,
    }

    const MAX_PENDING_ENTRIES: usize = 128;
    const MAX_DISCOVERED_ENTRIES: usize = 256;
    const MAX_ICON_CACHE_ENTRIES: usize = 256;
    const MAX_AGENT_CONFIG_BYTES: u64 = 4 * 1024 * 1024;

    struct OAuthSignInState {
        pending: HashMap<String, PendingSignIn>,
        gateway_owners: HashMap<String, GatewayOwner>,
        agent_owners: HashMap<String, AgentSignIn>,
        sign_outs: HashMap<String, u64>,
        next_attempt_id: u64,
    }

    impl OAuthSignInState {
        fn next_attempt_id(&mut self) -> u64 {
            self.next_attempt_id += 1;
            self.next_attempt_id
        }

        /// Replaces any attempt of this surface with the new start.
        fn begin_attempt(&mut self, attempt_key: &str) {
            self.pending.remove(attempt_key);
            self.gateway_owners.remove(attempt_key);
            self.agent_owners.remove(attempt_key);
        }

        fn clear_attempt_id(&mut self, attempt_key: &str, attempt_id: u64) -> bool {
            let pending = self
                .pending
                .get(attempt_key)
                .is_some_and(|attempt| attempt.attempt_id == attempt_id);
            if pending {
                self.pending.remove(attempt_key);
            }
            let owned = self
                .agent_owners
                .get(attempt_key)
                .is_some_and(|owner| owner.attempt_id == attempt_id);
            if owned {
                self.agent_owners.remove(attempt_key);
            }
            let gateway = self
                .gateway_owners
                .get(attempt_key)
                .is_some_and(|owner| owner.attempt_id == attempt_id);
            if gateway {
                self.gateway_owners.remove(attempt_key);
            }
            pending || owned || gateway
        }

        fn clear_agent_attempt_id(&mut self, attempt_key: &str, attempt_id: u64) -> bool {
            let owned = self
                .agent_owners
                .get(attempt_key)
                .is_some_and(|owner| owner.attempt_id == attempt_id);
            if owned {
                self.agent_owners.remove(attempt_key);
            }
            owned
        }

        fn remove_pending_attempt_id(&mut self, attempt_key: &str, attempt_id: u64) {
            let pending = self
                .pending
                .get(attempt_key)
                .is_some_and(|attempt| attempt.attempt_id == attempt_id);
            if pending {
                self.pending.remove(attempt_key);
            }
        }

        fn clear_grant_attempts(&mut self, grant_key: &str) {
            self.pending
                .retain(|_, attempt| attempt.grant_key != grant_key);
            self.gateway_owners
                .retain(|_, owner| owner.grant_key != grant_key);
        }

        fn clear_server_attempts(&mut self, server: &str) {
            self.pending.retain(|_, attempt| attempt.server != server);
            self.gateway_owners
                .retain(|_, owner| owner.server != server);
            self.agent_owners.retain(|_, owner| owner.server != server);
        }

        /// Expires only stale attempts on reads and completion. Capacity
        /// eviction belongs to insertion, so looking an attempt up never drops
        /// a valid owner when the map is full.
        fn expire_attempts(&mut self, now: i64) {
            let expired: Vec<(String, u64)> = self
                .pending
                .iter()
                .filter(|(_, attempt)| now - attempt.started_at > PENDING_TTL_MS)
                .map(|(key, attempt)| (key.clone(), attempt.attempt_id))
                .chain(
                    self.gateway_owners
                        .iter()
                        .filter(|(_, owner)| now - owner.started_at > PENDING_TTL_MS)
                        .map(|(key, owner)| (key.clone(), owner.attempt_id)),
                )
                .chain(
                    self.agent_owners
                        .iter()
                        .filter(|(_, owner)| now - owner.started_at > PENDING_TTL_MS)
                        .map(|(key, owner)| (key.clone(), owner.attempt_id)),
                )
                .collect();
            for (key, attempt_id) in expired {
                self.clear_attempt_id(&key, attempt_id);
            }
        }

        fn insert_pending(&mut self, key: String, attempt: PendingSignIn) {
            let evicted = evict_for_insert(
                &mut self.pending,
                &key,
                |attempt| attempt.started_at,
                |attempt| attempt.attempt_id,
            );
            for (evicted_key, attempt_id) in evicted {
                self.clear_attempt_id(&evicted_key, attempt_id);
            }
            self.pending.insert(key, attempt);
        }

        fn insert_gateway_owner(&mut self, key: String, owner: GatewayOwner) {
            let evicted = evict_for_insert(
                &mut self.gateway_owners,
                &key,
                |owner| owner.started_at,
                |owner| owner.attempt_id,
            );
            for (evicted_key, attempt_id) in evicted {
                self.clear_attempt_id(&evicted_key, attempt_id);
            }
            self.gateway_owners.insert(key, owner);
        }

        fn insert_agent_owner(&mut self, key: String, owner: AgentSignIn) {
            let evicted = evict_for_insert(
                &mut self.agent_owners,
                &key,
                |owner| owner.started_at,
                |owner| owner.attempt_id,
            );
            for (evicted_key, attempt_id) in evicted {
                self.clear_attempt_id(&evicted_key, attempt_id);
            }
            self.agent_owners.insert(key, owner);
        }
    }

    type KeyedLockMap = Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>;

    struct KeyedLockGuard {
        inner: Arc<McpGatewayInner>,
        key: String,
        _guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    }

    impl Drop for KeyedLockGuard {
        fn drop(&mut self) {
            self._guard.take();
            let mut locks = self
                .inner
                .refresh_locks
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if locks
                .get(&self.key)
                .is_some_and(|arc| Arc::strong_count(arc) == 1)
            {
                locks.remove(&self.key);
            }
        }
    }

    /// Makes room for a new key in a bounded attempt map, returning the
    /// evicted `(key, attempt_id)` pairs so callers can clear paired ownership.
    /// Updating an existing key does not evict another attempt.
    fn evict_for_insert<V>(
        map: &mut HashMap<String, V>,
        key: &str,
        started_at: impl Fn(&V) -> i64,
        attempt_id: impl Fn(&V) -> u64,
    ) -> Vec<(String, u64)> {
        if map.contains_key(key) {
            return Vec::new();
        }
        let mut evicted = Vec::new();
        while map.len() >= MAX_PENDING_ENTRIES {
            let Some(oldest) = map
                .iter()
                .min_by_key(|(_, value)| started_at(value))
                .map(|(key, value)| (key.clone(), attempt_id(value)))
            else {
                break;
            };
            map.remove(&oldest.0);
            evicted.push(oldest);
        }
        evicted
    }

    type EnvironmentServerEntry = (String, Value, bool, String);
    type EnvironmentServers = (bool, Vec<EnvironmentServerEntry>);
    type AgentConfigSource<'a> = (&'a str, &'a str, PathBuf, fn(&str) -> Vec<FoundMcpServer>);
    type OwnedAgentConfigSource = (String, String, PathBuf, fn(&str) -> Vec<FoundMcpServer>);

    pub(crate) struct McpGatewayInner {
        secrets_dir: PathBuf,
        documents: Arc<dyn DocumentStore>,
        http: reqwest::Client,
        sign_in: Mutex<OAuthSignInState>,
        discovered: Mutex<HashMap<String, DiscoveryEntry>>,
        unsaved: Mutex<HashMap<String, StoredToken>>,
        refresh_locks: KeyedLockMap,
        icon_cache: Mutex<HashMap<String, IconCacheEntry>>,
        server_epochs: Mutex<HashMap<String, u64>>,
    }

    type GatewayInstances = Mutex<Vec<(PathBuf, Weak<McpGatewayInner>)>>;

    /// Live gateways by secrets directory, so a settings write that removes
    /// or changes an MCP server can revoke the grant and any in-flight attempt
    /// without changing `AppState`'s construction order.
    static GATEWAY_INSTANCES: LazyLock<GatewayInstances> = LazyLock::new(|| Mutex::new(Vec::new()));

    fn register_gateway(secrets_dir: &Path, inner: &Arc<McpGatewayInner>) {
        let mut instances = GATEWAY_INSTANCES.lock().unwrap_or_else(|e| e.into_inner());
        instances.retain(|(_, weak)| weak.strong_count() > 0);
        instances.retain(|(dir, _)| dir != secrets_dir);
        instances.push((secrets_dir.to_path_buf(), Arc::downgrade(inner)));
    }

    fn gateway_instances_for(secrets_dir: &Path) -> Vec<Arc<McpGatewayInner>> {
        let mut instances = GATEWAY_INSTANCES.lock().unwrap_or_else(|e| e.into_inner());
        let mut live = Vec::new();
        instances.retain(|(dir, weak)| {
            let Some(inner) = weak.upgrade() else {
                return false;
            };
            if dir == secrets_dir {
                live.push(inner);
            }
            true
        });
        live
    }

    #[derive(Clone)]
    pub(crate) struct McpGatewayService {
        inner: Arc<McpGatewayInner>,
    }

    impl std::ops::Deref for McpGatewayService {
        type Target = McpGatewayInner;
        fn deref(&self) -> &Self::Target {
            &self.inner
        }
    }

    impl McpGatewayInner {
        fn grant_generation(&self, key: &str) -> u64 {
            self.sign_in
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sign_outs
                .get(key)
                .copied()
                .unwrap_or(0)
        }

        /// The stored or unsaved grant for `key`, without matching it to a
        /// transport. Used only while choosing which grants to keep.
        fn raw_token(&self, key: &str) -> Option<StoredToken> {
            if let Some(held) = self
                .unsaved
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(key)
                .cloned()
            {
                return Some(held);
            }
            let path = self.secrets_dir.join(format!("{key}.bin"));
            let bytes = self.documents.read_optional(&path).ok()??;
            serde_json::from_slice::<StoredToken>(&bytes).ok()
        }

        /// Removes the grant and any attempt for `grant_key`, and bumps the
        /// grant generation so an in-flight exchange or refresh cannot write it
        /// back.
        fn revoke_grant_key(&self, grant_key: &str) -> std::io::Result<()> {
            let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
            *sign_in.sign_outs.entry(grant_key.to_owned()).or_insert(0) += 1;
            sign_in.clear_grant_attempts(grant_key);
            self.unsaved
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(grant_key);
            let path = self.secrets_dir.join(format!("{grant_key}.bin"));
            match self.documents.remove(&path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e),
            }
        }
    }

    impl McpGatewayService {
        pub(crate) fn new(secrets_dir: PathBuf, documents: Arc<dyn DocumentStore>) -> Self {
            let http = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(REQUEST_TIMEOUT)
                .build()
                .expect("reqwest client");
            let inner = Arc::new(McpGatewayInner {
                secrets_dir,
                documents,
                http,
                sign_in: Mutex::new(OAuthSignInState {
                    pending: HashMap::new(),
                    gateway_owners: HashMap::new(),
                    agent_owners: HashMap::new(),
                    sign_outs: HashMap::new(),
                    next_attempt_id: 0,
                }),
                discovered: Mutex::new(HashMap::new()),
                unsaved: Mutex::new(HashMap::new()),
                refresh_locks: Mutex::new(HashMap::new()),
                icon_cache: Mutex::new(HashMap::new()),
                server_epochs: Mutex::new(HashMap::new()),
            });
            register_gateway(&inner.secrets_dir, &inner);
            Self { inner }
        }

        async fn acquire_lock(&self, key: &str) -> KeyedLockGuard {
            let lock = {
                let mut locks = self.refresh_locks.lock().unwrap_or_else(|e| e.into_inner());
                locks.retain(|_, arc| Arc::strong_count(arc) > 1);
                locks
                    .entry(key.to_owned())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                    .clone()
            };
            let guard = lock.lock_owned().await;
            KeyedLockGuard {
                inner: self.inner.clone(),
                key: key.to_owned(),
                _guard: Some(guard),
            }
        }

        fn insert_discovered(&self, url: String, entry: DiscoveryEntry) {
            let now = entry.at;
            let mut cache = self.discovered.lock().unwrap_or_else(|e| e.into_inner());
            cache.retain(|_, v| now - v.at < DISCOVERY_TTL_MS);
            if !cache.contains_key(&url) {
                while cache.len() >= MAX_DISCOVERED_ENTRIES {
                    let Some(oldest) = cache
                        .iter()
                        .min_by_key(|(_, v)| v.at)
                        .map(|(k, _)| k.clone())
                    else {
                        break;
                    };
                    cache.remove(&oldest);
                }
            }
            cache.insert(url, entry);
        }

        fn insert_icon_cache(&self, key: String, entry: IconCacheEntry) {
            let now = entry.at;
            let mut cache = self.icon_cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.retain(|_, v| {
                let ttl = if v.icon.is_some() {
                    FOUND_TTL_MS
                } else {
                    MISSING_TTL_MS
                };
                now - v.at < ttl
            });
            if !cache.contains_key(&key) {
                while cache.len() >= MAX_ICON_CACHE_ENTRIES {
                    let Some(oldest) = cache
                        .iter()
                        .min_by_key(|(_, v)| v.at)
                        .map(|(k, _)| k.clone())
                    else {
                        break;
                    };
                    cache.remove(&oldest);
                }
            }
            cache.insert(key, entry);
        }

        pub(crate) fn server_changed(&self, name: &str) {
            let mut epochs = self.server_epochs.lock().unwrap_or_else(|e| e.into_inner());
            let entry = epochs.entry(name.to_owned()).or_insert(0);
            *entry += 1;
        }

        fn clear_attempt(&self, attempt_key: &str) {
            let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
            sign_in.pending.remove(attempt_key);
            sign_in.gateway_owners.remove(attempt_key);
            sign_in.agent_owners.remove(attempt_key);
            sign_in.expire_attempts(now_ms());
        }

        fn clear_attempt_id(&self, attempt_key: &str, attempt_id: u64) {
            self.sign_in
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear_attempt_id(attempt_key, attempt_id);
        }

        fn clear_agent_attempt_id(&self, attempt_key: &str, attempt_id: u64) -> bool {
            self.sign_in
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear_agent_attempt_id(attempt_key, attempt_id)
        }

        /// Records a native sign-in only after the provider's `start`
        /// succeeded, bound to the flow it returned and to the live session it
        /// ran in: `started_in` is the session captured before that `start`
        /// was awaited, and it must still be the thread's live session. Returns
        /// false, recording nothing and clearing nothing, when its session ended
        /// or was replaced while the start waited. Replaces any earlier attempt
        /// on this surface.
        async fn begin_agent_attempt(
            &self,
            state: &AppState,
            owner: &ThreadSignInKey,
            started_in: &LiveSessionRef,
            authorization_url: &str,
        ) -> bool {
            let ThreadSignInKey {
                thread_id,
                provider_thread_id,
                server,
            } = owner;
            let still_started_in = {
                let store = state.store.read().await;
                matches!(
                    native_session_state(&store, thread_id, provider_thread_id),
                    NativeSessionState::Live(session) if &session == started_in
                )
            };
            if !still_started_in {
                return false;
            }
            let attempt_key = thread_attempt_key(owner);
            let flow = NativeCallbackFlow::from_authorization_url(authorization_url);
            let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
            let started_at = now_ms();
            sign_in.begin_attempt(&attempt_key);
            sign_in.expire_attempts(started_at);
            let attempt_id = sign_in.next_attempt_id();
            sign_in.insert_agent_owner(
                attempt_key,
                AgentSignIn {
                    attempt_id,
                    server: server.clone(),
                    started_at,
                    session: started_in.clone(),
                    flow,
                },
            );
            true
        }

        #[cfg(test)]
        pub(crate) fn expire_provider_attempt_for_test(
            &self,
            thread_id: &str,
            provider_thread_id: &str,
            server: &str,
        ) {
            let key = thread_attempt_key(&ThreadSignInKey {
                thread_id: thread_id.to_owned(),
                provider_thread_id: provider_thread_id.to_owned(),
                server: server.to_owned(),
            });
            let by_ms = PENDING_TTL_MS + 1;
            let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(attempt) = sign_in.pending.get_mut(&key) {
                attempt.started_at = attempt.started_at.saturating_sub(by_ms);
            }
            if let Some(owner) = sign_in.gateway_owners.get_mut(&key) {
                owner.started_at = owner.started_at.saturating_sub(by_ms);
            }
            if let Some(owner) = sign_in.agent_owners.get_mut(&key) {
                owner.started_at = owner.started_at.saturating_sub(by_ms);
            }
        }

        #[cfg(test)]
        pub(crate) async fn begin_native_attempt_for_test(
            &self,
            state: &AppState,
            thread_id: &str,
            provider_thread_id: &str,
            server: &str,
            authorization_url: Option<&str>,
        ) -> bool {
            let owner = ThreadSignInKey {
                thread_id: thread_id.to_owned(),
                provider_thread_id: provider_thread_id.to_owned(),
                server: server.to_owned(),
            };
            let started_in = {
                let store = state.store.read().await;
                native_session_state(&store, thread_id, provider_thread_id)
            };
            let NativeSessionState::Live(session) = started_in else {
                return false;
            };
            // An already connected server reports no address: it has no flow a
            // callback could complete.
            let Some(authorization_url) = authorization_url else {
                return false;
            };
            self.begin_agent_attempt(state, &owner, &session, authorization_url)
                .await
        }

        /// `native_start_reply` for a provider's own start answered by the test
        /// instead of a live agent process. `ran_in_session` is the provider
        /// session the start ran in, which the RPC captures from the thread's
        /// live session before awaiting the agent.
        #[cfg(test)]
        pub(crate) async fn native_start_reply_for_test(
            &self,
            state: &Arc<AppState>,
            params: &Value,
            ran_in_session: &str,
            gateway_detail: Option<&str>,
            started: Result<
                crate::provider_mcp_sign_in::SignInStart,
                crate::provider_mcp_sign_in::SignInFailure,
            >,
        ) -> Reply {
            let thread_id =
                crate::settings::schema::trim(params["threadId"].as_str().unwrap_or_default());
            let provider_thread_id = crate::settings::schema::trim(
                params["providerThreadId"].as_str().unwrap_or_default(),
            );
            let server =
                crate::settings::schema::trim(params["server"].as_str().unwrap_or_default());
            let owner = ThreadSignInKey {
                thread_id: thread_id.to_owned(),
                provider_thread_id: provider_thread_id.to_owned(),
                server: server.to_owned(),
            };
            let started_in = {
                let store = state.store.read().await;
                match native_session_state(&store, thread_id, provider_thread_id) {
                    NativeSessionState::Live(current) => NativeSessionState::Live(LiveSessionRef {
                        provider_session_id: ran_in_session.to_owned(),
                        ..current
                    }),
                    ended => ended,
                }
            };
            self.native_start_reply(
                state,
                &owner,
                &started_in,
                gateway_detail.map(str::to_owned),
                started,
            )
            .await
        }

        #[cfg(test)]
        pub(crate) fn agent_attempts_for_test(&self) -> usize {
            self.sign_in
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .agent_owners
                .len()
        }

        #[cfg(test)]
        pub(crate) fn override_agent_session_for_test(
            &self,
            thread_id: &str,
            provider_thread_id: &str,
            server: &str,
            provider_session_id: &str,
        ) -> bool {
            let key = thread_attempt_key(&ThreadSignInKey {
                thread_id: thread_id.to_owned(),
                provider_thread_id: provider_thread_id.to_owned(),
                server: server.to_owned(),
            });
            let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
            let Some(owner) = sign_in.agent_owners.get_mut(&key) else {
                return false;
            };
            owner.session.provider_session_id = provider_session_id.to_owned();
            true
        }

        #[cfg(test)]
        pub(crate) fn server_epoch(&self, name: &str) -> u64 {
            self.server_epochs
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(name)
                .copied()
                .unwrap_or(0)
        }

        fn secret_path(&self, key: &str) -> PathBuf {
            self.secrets_dir.join(format!("{key}.bin"))
        }

        fn read_stored(&self, server_name: &str, transport: &Value) -> Option<StoredToken> {
            let url = (transport["type"] == "http")
                .then(|| transport["url"].as_str())
                .flatten()?;
            let key = oauth_secret_key(server_name, url);
            let token = {
                let held = self
                    .unsaved
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&key)
                    .cloned();
                match held {
                    Some(token) => token,
                    None => {
                        let bytes = self
                            .documents
                            .read_optional(&self.secret_path(&key))
                            .ok()??;
                        serde_json::from_slice::<StoredToken>(&bytes).ok()?
                    }
                }
            };
            if token.url == url
                && grant_matches(
                    transport,
                    token.configured_client,
                    &token.client_id,
                    &token.issuer,
                    &token.token_endpoint,
                )
            {
                Some(token)
            } else {
                None
            }
        }

        fn write_stored(
            &self,
            server_name: &str,
            url: &str,
            token: &StoredToken,
        ) -> std::io::Result<()> {
            let key = oauth_secret_key(server_name, url);
            let bytes = serde_json::to_vec(token).map_err(std::io::Error::other)?;
            self.documents.create_private_dir_all(&self.secrets_dir)?;
            self.documents
                .write(&self.secret_path(&key), &bytes, WriteMode::Private)
        }

        fn forget_stored(&self, server_name: &str, url: &str) {
            let key = oauth_secret_key(server_name, url);
            self.unsaved
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&key);
            let _ = self.documents.remove(&self.secret_path(&key));
        }

        pub(crate) fn holds_token(&self, server_name: &str, transport: &Value) -> bool {
            let Some(token) = self.read_stored(server_name, transport) else {
                return false;
            };
            token.refresh_token.is_some() || token.expires_at.is_none_or(|exp| exp > now_ms())
        }

        async fn send_json(
            &self,
            req: reqwest::RequestBuilder,
        ) -> Result<(u16, Option<Value>), ()> {
            let resp = tokio::time::timeout(
                REQUEST_TIMEOUT,
                req.header(reqwest::header::ACCEPT, "application/json")
                    .send(),
            )
            .await
            .map_err(|_| ())?
            .map_err(|_| ())?;
            let status = resp.status().as_u16();
            let bytes = read_capped_bytes(resp, MAX_RESPONSE_BYTES).await;
            let body = bytes
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                .filter(Value::is_object);
            Ok((status, body))
        }

        async fn metadata(&self, url: &str) -> Option<Value> {
            let (status, body) = self.send_json(self.http.get(url)).await.ok()?;
            (status == 200).then_some(body).flatten()
        }

        async fn challenged_metadata(&self, resource: &Url) -> Option<Value> {
            let resp =
                tokio::time::timeout(REQUEST_TIMEOUT, self.http.get(resource.as_str()).send())
                    .await
                    .ok()?
                    .ok()?;
            if resp.status().as_u16() != 401 {
                return None;
            }
            let challenge = resp
                .headers()
                .get(reqwest::header::WWW_AUTHENTICATE)
                .and_then(|v| v.to_str().ok())?;
            static RESOURCE_METADATA_RE: LazyLock<Regex> =
                LazyLock::new(|| Regex::new(r#"(?i)resource_metadata="([^"]+)""#).unwrap());
            let named = RESOURCE_METADATA_RE.captures(challenge)?.get(1)?.as_str();
            let target = parse_credential_destination(named)?;
            if target.origin() != resource.origin() {
                return None;
            }
            self.metadata(target.as_str()).await
        }

        async fn discover(&self, url: &str) -> Option<Discovery> {
            let now = now_ms();
            if let Some(cached) = self
                .discovered
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(url)
            {
                if now - cached.at < DISCOVERY_TTL_MS {
                    return cached.value.clone();
                }
            }
            let resource = parse_credential_destination(url)?;
            let origin = resource.origin().ascii_serialization();
            let resource_path = if resource.path() == "/" {
                ""
            } else {
                resource.path()
            };
            let protected_resource = match self
                .metadata(&format!(
                    "{origin}/.well-known/oauth-protected-resource{resource_path}"
                ))
                .await
            {
                Some(v) => Some(v),
                None => match self
                    .metadata(&format!("{origin}/.well-known/oauth-protected-resource"))
                    .await
                {
                    Some(v) => Some(v),
                    None => self.challenged_metadata(&resource).await,
                },
            };
            if let Some(named) = protected_resource
                .as_ref()
                .and_then(|pr| pr.get("resource"))
                .and_then(Value::as_str)
            {
                if !same_identifier(named, url) {
                    self.insert_discovered(
                        url.to_owned(),
                        DiscoveryEntry {
                            at: now,
                            value: None,
                        },
                    );
                    return None;
                }
            }
            let issuer_text = protected_resource
                .as_ref()
                .and_then(|pr| pr.get("authorization_servers"))
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(Value::as_str)
                .unwrap_or(&origin);
            let issuer = parse_credential_destination(issuer_text)?;
            let issuer_origin = issuer.origin().ascii_serialization();
            let issuer_path = if issuer.path() == "/" {
                ""
            } else {
                issuer.path()
            };
            let mut auth_server = self
                .metadata(&format!(
                    "{issuer_origin}/.well-known/oauth-authorization-server{issuer_path}"
                ))
                .await;
            if auth_server.is_none() {
                auth_server = self
                    .metadata(&format!(
                        "{issuer_origin}/.well-known/openid-configuration{issuer_path}"
                    ))
                    .await;
            }
            if auth_server.is_none() && !issuer_path.is_empty() {
                auth_server = self
                    .metadata(&format!(
                        "{issuer_origin}{issuer_path}/.well-known/openid-configuration"
                    ))
                    .await;
            }
            let value = discovery_from(
                issuer.as_str(),
                protected_resource.as_ref(),
                auth_server.as_ref(),
            );
            self.insert_discovered(
                url.to_owned(),
                DiscoveryEntry {
                    at: now,
                    value: value.clone(),
                },
            );
            value
        }

        async fn token_request(
            &self,
            server_name: &str,
            endpoint: &str,
            mut form: Vec<(&str, String)>,
            client_id: &str,
            client_secret: Option<&str>,
            basic_auth_only: bool,
        ) -> Result<(String, Option<String>, Option<i64>), OAuthError> {
            form.push(("client_id", client_id.to_owned()));
            let mut req = self.http.post(endpoint);
            if let Some(secret) = client_secret {
                if basic_auth_only {
                    const URI_COMPONENT: &percent_encoding::AsciiSet =
                        &percent_encoding::NON_ALPHANUMERIC
                            .remove(b'-')
                            .remove(b'_')
                            .remove(b'.')
                            .remove(b'!')
                            .remove(b'~')
                            .remove(b'*')
                            .remove(b'\'')
                            .remove(b'(')
                            .remove(b')');
                    let encoded_id =
                        percent_encoding::utf8_percent_encode(client_id, URI_COMPONENT).to_string();
                    let encoded_secret =
                        percent_encoding::utf8_percent_encode(secret, URI_COMPONENT).to_string();
                    req = req.basic_auth(encoded_id, Some(encoded_secret));
                } else {
                    form.push(("client_secret", secret.to_owned()));
                }
            }
            let (status, body) = self.send_json(req.form(&form)).await.map_err(|()| {
                OAuthError::new(
                    server_name,
                    format!("Couldn't reach {server_name}'s sign-in server."),
                )
            })?;
            if status == 200 {
                if let Some(access_token) = body
                    .as_ref()
                    .and_then(|b| b.get("access_token"))
                    .and_then(Value::as_str)
                {
                    let refresh_token = body
                        .as_ref()
                        .and_then(|b| b.get("refresh_token"))
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let expires_at = body
                        .as_ref()
                        .and_then(|b| b.get("expires_in"))
                        .and_then(Value::as_f64)
                        .map(|secs| now_ms() + (secs * 1000.0) as i64);
                    return Ok((access_token.to_owned(), refresh_token, expires_at));
                }
            }
            let sent = body
                .as_ref()
                .and_then(|b| b.get("error"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let code = if OAUTH_ERROR_CODES.contains(&sent) {
                sent
            } else {
                ""
            };
            let detail = if code == "invalid_client" {
                format!("{server_name} didn't accept the client. Check its client ID and secret.")
            } else if code.is_empty() {
                format!("{server_name} didn't accept the sign-in. Start again.")
            } else {
                format!("{server_name} didn't accept the sign-in ({code}). Start again.")
            };
            if matches!(status, 400 | 401) && code == "invalid_grant" {
                Err(OAuthError::rejected(server_name, detail))
            } else {
                Err(OAuthError::new(server_name, detail))
            }
        }

        async fn register_client(
            &self,
            server_name: &str,
            endpoint: &str,
            redirect_uri: &str,
        ) -> Result<(String, Option<String>), OAuthError> {
            let payload = json!({
                "client_name": "T3 Code",
                "redirect_uris": [redirect_uri],
                "grant_types": ["authorization_code", "refresh_token"],
                "response_types": ["code"],
                "token_endpoint_auth_method": "none",
            });
            let (_, body) = self
                .send_json(self.http.post(endpoint).json(&payload))
                .await
                .map_err(|()| {
                    OAuthError::new(
                        server_name,
                        format!("Couldn't reach {server_name}'s sign-in server."),
                    )
                })?;
            let Some(client_id) = body
                .as_ref()
                .and_then(|b| b.get("client_id"))
                .and_then(Value::as_str)
            else {
                return Err(OAuthError::new(
                    server_name,
                    format!("{server_name} didn't register T3 Code as a client."),
                ));
            };
            let issued_secret = body
                .as_ref()
                .and_then(|b| b.get("client_secret"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            Ok((client_id.to_owned(), issued_secret))
        }

        async fn oauth_start(
            &self,
            server_name: &str,
            transport: &Value,
            owner: Option<ThreadSignInKey>,
        ) -> Result<String, OAuthError> {
            let Some(url) = (transport["type"] == "http")
                .then(|| transport["url"].as_str())
                .flatten()
            else {
                return Err(OAuthError::new(
                    server_name,
                    format!("{server_name} runs locally; it has no sign-in."),
                ));
            };
            let key = oauth_secret_key(server_name, url);
            let start_attempt_key = attempt_key(server_name, owner.as_ref());
            let sign_outs_at_start = {
                let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
                sign_in.begin_attempt(&start_attempt_key);
                sign_in.expire_attempts(now_ms());
                sign_in.sign_outs.get(&key).copied().unwrap_or(0)
            };
            let Some(discovery) = self.discover(url).await else {
                return Err(OAuthError::new(
                    server_name,
                    format!("{server_name} doesn't offer an OAuth sign-in."),
                ));
            };
            if !token_endpoint_trusted(transport, &discovery.issuer, &discovery.token_endpoint) {
                return Err(OAuthError::untrusted(
                    server_name,
                    format!(
                        "{server_name} sends its sign-in to a server it doesn't trust. Set its OAuth issuer and token endpoint to trust them."
                    ),
                ));
            }
            let port: u16 = rand::thread_rng().gen_range(20_000..=60_000);
            let redirect_uri = format!("http://127.0.0.1:{port}/callback");
            let registered = configured_oauth(transport)
                .and_then(|o| o.get("clientId"))
                .and_then(Value::as_str);
            let (client_id, issued_client_secret) = if let Some(cid) = registered {
                if !configured_issuer_allowed(transport, &discovery.issuer) {
                    return Err(OAuthError::untrusted(
                        server_name,
                        format!(
                            "{server_name} sends its sign-in to a server it doesn't trust. Set its OAuth issuer and token endpoint to trust them."
                        ),
                    ));
                }
                (cid.to_owned(), None)
            } else if let Some(reg_ep) = &discovery.registration_endpoint {
                self.register_client(server_name, reg_ep, &redirect_uri)
                    .await?
            } else {
                return Err(OAuthError::new(
                    server_name,
                    format!(
                        "{server_name} needs a client you register with it. Add its client ID (and secret) to the server."
                    ),
                ));
            };
            let verifier = random_b64url(32);
            let state = random_b64url(16);
            let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
            let mut auth_url = Url::parse(&discovery.authorization_endpoint).map_err(|_| {
                OAuthError::new(
                    server_name,
                    format!("{server_name} doesn't offer an OAuth sign-in."),
                )
            })?;
            let is_google = auth_url
                .host_str()
                .is_some_and(|h| h.ends_with("google.com"));
            {
                let mut set_params: Vec<(&str, String)> = vec![
                    ("response_type", "code".into()),
                    ("client_id", client_id.clone()),
                    ("redirect_uri", redirect_uri.clone()),
                    ("state", state.clone()),
                    ("code_challenge", challenge.clone()),
                    ("code_challenge_method", "S256".into()),
                    ("resource", url.to_owned()),
                ];
                if !discovery.scopes.is_empty() {
                    set_params.push(("scope", discovery.scopes.join(" ")));
                }
                if is_google {
                    set_params.push(("access_type", "offline".into()));
                    set_params.push(("prompt", "consent".into()));
                }
                let kept: Vec<(String, String)> = auth_url
                    .query_pairs()
                    .filter(|(k, _)| !set_params.iter().any(|(sk, _)| *sk == k.as_ref()))
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect();
                let mut pairs = auth_url.query_pairs_mut();
                pairs.clear();
                for (k, v) in kept {
                    pairs.append_pair(&k, &v);
                }
                for (k, v) in &set_params {
                    pairs.append_pair(k, v);
                }
            }
            let started_at = now_ms();
            {
                let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
                let current_sign_outs = sign_in.sign_outs.get(&key).copied().unwrap_or(0);
                if current_sign_outs != sign_outs_at_start {
                    return Err(OAuthError::new(
                        server_name,
                        format!("Start the sign-in to {server_name} again."),
                    ));
                }
                sign_in.expire_attempts(started_at);
                let attempt_id = sign_in.next_attempt_id();
                let owner_key = start_attempt_key.clone();
                let owner_grant_key = key.clone();
                sign_in.insert_pending(
                    start_attempt_key,
                    PendingSignIn {
                        attempt_id,
                        grant_key: key,
                        server: server_name.to_owned(),
                        transport: transport.clone(),
                        claimed: false,
                        started_at,
                        configured_client: registered.is_some(),
                        state,
                        verifier,
                        redirect_uri,
                        client_id,
                        issued_client_secret,
                        discovery,
                        url: url.to_owned(),
                    },
                );
                if owner.is_some() {
                    sign_in.insert_gateway_owner(
                        owner_key,
                        GatewayOwner {
                            attempt_id,
                            server: server_name.to_owned(),
                            grant_key: owner_grant_key,
                            started_at,
                        },
                    );
                }
            }
            Ok(auth_url.to_string())
        }

        /// Claims the single matching callback for exchange. A stale attempt is
        /// removed; a mismatched paste keeps the attempt; a claimed attempt can
        /// never be redeemed twice.
        fn claim_attempt(
            &self,
            attempt_key: &str,
            server_name: &str,
            transport: &Value,
            callback_url: &str,
            expected_attempt_id: Option<u64>,
        ) -> Result<ClaimedSignIn, OAuthError> {
            let url = (transport["type"] == "http")
                .then(|| transport["url"].as_str())
                .flatten()
                .unwrap_or_default();
            let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
            let now = now_ms();
            let Some(attempt) = sign_in.pending.get(attempt_key).cloned() else {
                return Err(OAuthError::new(
                    server_name,
                    format!("Start the sign-in to {server_name} again."),
                ));
            };
            // A newer start replaced the attempt this callback belonged to:
            // reject the old callback without touching the current one.
            if expected_attempt_id.is_some_and(|attempt_id| attempt.attempt_id != attempt_id) {
                return Err(OAuthError::new(
                    server_name,
                    format!("Start the sign-in to {server_name} again."),
                ));
            }
            if attempt.claimed {
                return Err(OAuthError::new(
                    server_name,
                    format!("Start the sign-in to {server_name} again."),
                ));
            }
            let stale = now - attempt.started_at > PENDING_TTL_MS
                || attempt.url != url
                || !grant_matches(
                    transport,
                    Some(attempt.configured_client),
                    &attempt.client_id,
                    &attempt.discovery.issuer,
                    &attempt.discovery.token_endpoint,
                );
            if stale {
                sign_in.clear_attempt_id(attempt_key, attempt.attempt_id);
                return Err(OAuthError::new(
                    server_name,
                    format!("Start the sign-in to {server_name} again."),
                ));
            }
            let Some(callback) = parse_pasted(callback_url) else {
                return Err(OAuthError::new(
                    server_name,
                    "That isn't an address. Paste the whole address from your browser.",
                ));
            };
            let callback_base = format!(
                "{}{}",
                callback.origin().ascii_serialization(),
                callback.path()
            );
            let cb_state = callback
                .query_pairs()
                .find(|(k, _)| k == "state")
                .map(|(_, v)| v.into_owned());
            if callback_base != attempt.redirect_uri
                || cb_state.as_deref() != Some(attempt.state.as_str())
            {
                return Err(OAuthError::new(
                    server_name,
                    "That address isn't from this sign-in. Paste the address your browser went to after you approved.",
                ));
            }
            let code = callback
                .query_pairs()
                .find(|(k, _)| k == "code")
                .map(|(_, v)| v.into_owned());
            let Some(code) = code else {
                let err_param = callback
                    .query_pairs()
                    .find(|(k, _)| k == "error")
                    .map(|(_, v)| v.into_owned());
                let detail = if err_param.as_deref() == Some("access_denied") {
                    format!("The sign-in to {server_name} was declined.")
                } else {
                    format!("{server_name} didn't finish the sign-in. Start again.")
                };
                sign_in.clear_attempt_id(attempt_key, attempt.attempt_id);
                return Err(OAuthError::new(server_name, detail));
            };
            let grant_key = attempt.grant_key.clone();
            let generation = sign_in.sign_outs.get(&grant_key).copied().unwrap_or(0);
            if let Some(current) = sign_in.pending.get_mut(attempt_key) {
                current.claimed = true;
            }
            Ok(ClaimedSignIn {
                attempt_key: attempt_key.to_owned(),
                attempt,
                code,
                grant_key,
                sign_out_generation: generation,
                transport: transport.clone(),
            })
        }

        async fn exchange_claim(
            &self,
            server_name: &str,
            claimed: &ClaimedSignIn,
        ) -> Result<StoredToken, OAuthError> {
            let attempt = &claimed.attempt;
            let secret = attempt.issued_client_secret.clone().or_else(|| {
                attempt
                    .configured_client
                    .then(|| configured_secret(&claimed.transport).map(str::to_owned))
                    .flatten()
            });
            let (access_token, refresh_token, expires_at) = self
                .token_request(
                    server_name,
                    &attempt.discovery.token_endpoint,
                    vec![
                        ("grant_type", "authorization_code".into()),
                        ("code", claimed.code.clone()),
                        ("redirect_uri", attempt.redirect_uri.clone()),
                        ("code_verifier", attempt.verifier.clone()),
                        ("resource", attempt.url.clone()),
                    ],
                    &attempt.client_id,
                    secret.as_deref(),
                    attempt.discovery.basic_auth_only,
                )
                .await?;
            Ok(StoredToken {
                access_token,
                refresh_token,
                expires_at,
                token_endpoint: attempt.discovery.token_endpoint.clone(),
                client_id: attempt.client_id.clone(),
                issued_client_secret: attempt.issued_client_secret.clone(),
                configured_client: attempt.configured_client.then_some(true),
                issuer: attempt.discovery.issuer.clone(),
                basic_auth: attempt.discovery.basic_auth_only.then_some(true),
                resource: attempt.url.clone(),
                url: attempt.url.clone(),
            })
        }

        /// Drops the claimed callback and its secrets. Gateway ownership is kept
        /// until a new start, sign-out or policy drift so a failed exchange
        /// cannot fall through to the agent's own sign-in.
        fn abandon_claim(&self, claimed: &ClaimedSignIn) {
            self.sign_in
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove_pending_attempt_id(&claimed.attempt_key, claimed.attempt.attempt_id);
        }

        /// Saves a grant only while its attempt is still current and no sign-out,
        /// revocation or policy cleanup superseded it during the exchange.
        async fn save_claim(
            &self,
            server_name: &str,
            claimed: &ClaimedSignIn,
            grant: &StoredToken,
        ) -> Result<(), OAuthError> {
            let _guard = self.acquire_lock(&claimed.grant_key).await;
            let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
            let still_current = sign_in
                .pending
                .get(&claimed.attempt_key)
                .is_some_and(|cur| cur.attempt_id == claimed.attempt.attempt_id && cur.claimed);
            let generation = sign_in
                .sign_outs
                .get(&claimed.grant_key)
                .copied()
                .unwrap_or(0);
            if !still_current || generation != claimed.sign_out_generation {
                sign_in.remove_pending_attempt_id(&claimed.attempt_key, claimed.attempt.attempt_id);
                return Err(OAuthError::new(
                    server_name,
                    format!("Start the sign-in to {server_name} again."),
                ));
            }
            if self
                .write_stored(server_name, &claimed.attempt.url, grant)
                .is_err()
            {
                sign_in.remove_pending_attempt_id(&claimed.attempt_key, claimed.attempt.attempt_id);
                return Err(OAuthError::new(
                    server_name,
                    format!("Couldn't save the sign-in to {server_name}."),
                ));
            }
            self.unsaved
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&claimed.grant_key);
            sign_in.remove_pending_attempt_id(&claimed.attempt_key, claimed.attempt.attempt_id);
            Ok(())
        }

        async fn fresh_token(
            &self,
            server_name: &str,
            transport: &Value,
            refused: Option<&str>,
        ) -> Option<StoredToken> {
            // Run inside a detached task so cancelling or dropping the caller
            // (e.g. client disconnect mid-refresh) cannot lose a rotated refresh token.
            let svc = self.clone();
            let server_name = server_name.to_owned();
            let transport = transport.clone();
            let refused = refused.map(str::to_owned);
            tokio::spawn(async move {
                svc.fresh_token_inner(&server_name, &transport, refused.as_deref())
                    .await
            })
            .await
            .ok()
            .flatten()
        }

        async fn fresh_token_inner(
            &self,
            server_name: &str,
            transport: &Value,
            refused: Option<&str>,
        ) -> Option<StoredToken> {
            let url = (transport["type"] == "http")
                .then(|| transport["url"].as_str())
                .flatten()?;
            let key = oauth_secret_key(server_name, url);
            let _guard = self.acquire_lock(&key).await;
            let generation = self.grant_generation(&key);
            let token = self.read_stored(server_name, transport)?;
            {
                // A sign-out or settings cleanup while reading must not let a
                // revoked grant through.
                let sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
                if sign_in.sign_outs.get(&key).copied().unwrap_or(0) != generation {
                    return None;
                }
                drop(sign_in);
                let mut unsaved = self.unsaved.lock().unwrap_or_else(|e| e.into_inner());
                if unsaved.contains_key(&key) && self.write_stored(server_name, url, &token).is_ok()
                {
                    unsaved.remove(&key);
                }
            }
            let now = now_ms();
            let rejected = refused.is_some_and(|r| r == token.access_token);
            if !rejected
                && token
                    .expires_at
                    .is_none_or(|exp| exp - now > REFRESH_MARGIN_MS)
            {
                let sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
                if sign_in.sign_outs.get(&key).copied().unwrap_or(0) != generation {
                    return None;
                }
                return Some(token);
            }
            let Some(refresh_token) = token.refresh_token.clone() else {
                if !rejected && token.expires_at.is_some_and(|exp| exp > now) {
                    let sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
                    if sign_in.sign_outs.get(&key).copied().unwrap_or(0) != generation {
                        return None;
                    }
                    return Some(token);
                }
                {
                    let sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
                    if sign_in.sign_outs.get(&key).copied().unwrap_or(0) != generation {
                        return None;
                    }
                }
                self.forget_stored(server_name, url);
                return None;
            };
            let secret = client_secret_of(transport, &token);
            let refreshed = self
                .token_request(
                    server_name,
                    &token.token_endpoint,
                    vec![
                        ("grant_type", "refresh_token".into()),
                        ("refresh_token", refresh_token.clone()),
                        ("resource", token.resource.clone()),
                    ],
                    &token.client_id,
                    secret.as_deref(),
                    token.basic_auth == Some(true),
                )
                .await;
            {
                let sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
                if sign_in.sign_outs.get(&key).copied().unwrap_or(0) != generation {
                    // Revoked while the refresh was in flight: the rotated
                    // grant must not be restored or handed out.
                    return None;
                }
                drop(sign_in);
                match refreshed {
                    Err(err) => {
                        let after = now_ms();
                        let usable = (!rejected && token.expires_at.is_some_and(|exp| exp > after))
                            .then_some(token);
                        if err.rejected && usable.is_none() {
                            self.forget_stored(server_name, url);
                        }
                        usable
                    }
                    Ok((access_token, next_refresh, expires_at)) => {
                        let next = StoredToken {
                            access_token,
                            refresh_token: next_refresh.or(Some(refresh_token)),
                            expires_at,
                            ..token
                        };
                        let sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
                        if sign_in.sign_outs.get(&key).copied().unwrap_or(0) != generation {
                            return None;
                        }
                        let write = self.write_stored(server_name, url, &next).is_ok();
                        let mut unsaved = self.unsaved.lock().unwrap_or_else(|e| e.into_inner());
                        if write {
                            unsaved.remove(&key);
                        } else {
                            unsaved.insert(key, next.clone());
                        }
                        Some(next)
                    }
                }
            }
        }

        pub(crate) async fn access_token(
            &self,
            server_name: &str,
            transport: &Value,
        ) -> Option<String> {
            self.fresh_token(server_name, transport, None)
                .await
                .map(|t| t.access_token)
        }

        /// A token for a request whose upstream refused `rejected`; a refresh
        /// goes ahead even when the stored token has not reached its margin.
        pub(crate) async fn access_token_after_rejection(
            &self,
            server_name: &str,
            transport: &Value,
            rejected: &str,
        ) -> Option<String> {
            self.fresh_token(server_name, transport, Some(rejected))
                .await
                .map(|t| t.access_token)
        }

        async fn answers(&self, url: &str) -> bool {
            tokio::time::timeout(REQUEST_TIMEOUT, self.http.head(url).send())
                .await
                .is_ok_and(|res| res.is_ok())
        }

        pub(crate) async fn oauth_status(
            &self,
            server_name: &str,
            transport: &Value,
        ) -> Option<&'static str> {
            let url = (transport["type"] == "http")
                .then(|| transport["url"].as_str())
                .flatten()?;
            parse_credential_destination(url)?;
            if self
                .fresh_token(server_name, transport, None)
                .await
                .is_some()
            {
                return Some("signed-in");
            }
            if self.discover(url).await.is_some() {
                return Some("signed-out");
            }
            if self.answers(url).await {
                return Some("no-sign-in");
            }
            self.discovered
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(url);
            Some("unreachable")
        }

        pub(crate) async fn oauth_sign_out(
            &self,
            server_name: &str,
            transport: &Value,
        ) -> Result<(), OAuthError> {
            let url = (transport["type"] == "http")
                .then(|| transport["url"].as_str())
                .flatten()
                .unwrap_or_default();
            let key = oauth_secret_key(server_name, url);
            self.sign_out_grant_key(server_name, &key).await
        }

        /// Signs out one grant key (name and expanded URL), clearing every
        /// attempt for that key and bumping its generation so an in-flight
        /// exchange or refresh cannot write it back.
        async fn sign_out_grant_key(
            &self,
            server_name: &str,
            grant_key: &str,
        ) -> Result<(), OAuthError> {
            let _guard = self.acquire_lock(grant_key).await;
            let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
            *sign_in.sign_outs.entry(grant_key.to_owned()).or_insert(0) += 1;
            sign_in.clear_grant_attempts(grant_key);
            sign_in.expire_attempts(now_ms());
            let removed = self.documents.remove(&self.secret_path(grant_key));
            if let Err(error) = &removed {
                if error.kind() != std::io::ErrorKind::NotFound {
                    return Err(OAuthError::new(
                        server_name,
                        format!("Couldn't sign out of {server_name}."),
                    ));
                }
            }
            self.unsaved
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(grant_key);
            Ok(())
        }

        /// Signs out every grant this server name reaches through environment
        /// or project overrides, and any attempt started for it.
        pub(crate) async fn sign_out_server(
            &self,
            state: &AppState,
            server_name: &str,
        ) -> Result<(), OAuthError> {
            let tools = state.settings.mcp_tools_settings().ok();
            let mut urls = Vec::new();
            if let Some(tools) = &tools {
                let mut collect = |entry: Option<&Value>| {
                    let Some(transport) = entry
                        .and_then(|entry| entry.get("transport"))
                        .filter(|transport| transport["type"] == "http")
                    else {
                        return;
                    };
                    let expanded = self.expand_transport(transport);
                    if let Some(url) = expanded["url"].as_str().filter(|url| !url.is_empty()) {
                        urls.push(url.to_owned());
                    }
                };
                collect(tools["mcpServers"].get(server_name));
                for project in tools["projectSettingsOverrides"]
                    .as_object()
                    .into_iter()
                    .flatten()
                    .map(|(_, project)| project)
                {
                    collect(project.get("mcpServers").and_then(|m| m.get(server_name)));
                }
            }
            let pending_urls: Vec<String> = self
                .sign_in
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pending
                .values()
                .filter(|attempt| attempt.server == server_name)
                .map(|attempt| attempt.url.clone())
                .collect();
            urls.extend(pending_urls);
            urls.sort();
            urls.dedup();
            for url in urls {
                self.sign_out_grant_key(server_name, &oauth_secret_key(server_name, &url))
                    .await?;
            }
            let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
            sign_in.clear_server_attempts(server_name);
            sign_in.expire_attempts(now_ms());
            Ok(())
        }

        // ── Server Icons (matching McpServerIcons.ts) ───────────────

        async fn fetch_image(
            &self,
            address: &str,
            headers: Option<&BTreeMap<String, String>>,
        ) -> Option<String> {
            let mut url = Url::parse(address).ok()?;
            if has_userinfo(&url) {
                return None;
            }
            for _ in 0..=MAX_REDIRECTS {
                let mut req = self.http.get(url.as_str());
                if let Some(hdrs) = headers {
                    for (k, v) in hdrs {
                        req = req.header(k.as_str(), v.as_str());
                    }
                }
                let resp = req.send().await.ok()?;
                let status = resp.status().as_u16();
                if (300..400).contains(&status) {
                    let location = resp
                        .headers()
                        .get(reqwest::header::LOCATION)
                        .and_then(|v| v.to_str().ok())?;
                    let next = url.join(location).ok()?;
                    if !redirect_allowed(&url, &next) {
                        return None;
                    }
                    url = next;
                    continue;
                }
                let content_type = resp
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .to_lowercase();
                let untyped_ico = url.path().ends_with(".ico")
                    && (content_type.is_empty() || content_type == "application/octet-stream");
                if status != 200 || !(content_type.starts_with("image/") || untyped_ico) {
                    return None;
                }
                let bytes = read_capped_bytes(resp, MAX_ICON_BYTES).await?;
                if bytes.is_empty() {
                    return None;
                }
                let mime = if content_type.starts_with("image/") {
                    content_type
                } else {
                    "image/x-icon".to_owned()
                };
                let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
                return Some(format!("data:{mime};base64,{encoded}"));
            }
            None
        }

        async fn advertised_icon_src(
            &self,
            url: &Url,
            headers: &BTreeMap<String, String>,
        ) -> Option<String> {
            let mut req = self
                .http
                .post(url.as_str())
                .header(
                    reqwest::header::ACCEPT,
                    "application/json, text/event-stream",
                )
                .json(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {},
                        "clientInfo": { "name": "t3-code", "version": "1.0.0" }
                    }
                }));
            for (k, v) in headers {
                req = req.header(k.as_str(), v.as_str());
            }
            let resp = req.send().await.ok()?;
            if resp.status().as_u16() != 200 {
                return None;
            }
            let content_type = resp
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_lowercase();
            let body: Value = if content_type.contains("text/event-stream") {
                read_sse_first_json(resp, MAX_RESPONSE_BYTES).await?
            } else {
                let bytes = read_capped_bytes(resp, MAX_RESPONSE_BYTES).await?;
                serde_json::from_slice(&bytes).ok()?
            };
            body["result"]["serverInfo"]["icons"][0]["src"]
                .as_str()
                .map(str::to_owned)
        }

        async fn lookup_icon(
            &self,
            destination: &Url,
            headers: Option<&BTreeMap<String, String>>,
        ) -> Option<String> {
            tokio::time::timeout(LOOKUP_TIMEOUT, async {
                if let Some(hdrs) = headers {
                    if let Some(source) = self.advertised_icon_src(destination, hdrs).await {
                        if source.starts_with("data:image/") {
                            if source.len() <= (MAX_ICON_BYTES * 4) / 3 + 64 {
                                return Some(source);
                            }
                        } else if let Ok(address) = destination.join(&source) {
                            if !has_userinfo(&address) && address.origin() == destination.origin() {
                                if let Some(icon) =
                                    self.fetch_image(address.as_str(), Some(hdrs)).await
                                {
                                    return Some(icon);
                                }
                            }
                        }
                    }
                }
                for candidate in favicon_candidates(destination) {
                    if let Some(icon) = self.fetch_image(&candidate, None).await {
                        return Some(icon);
                    }
                }
                None
            })
            .await
            .ok()
            .flatten()
        }

        pub(crate) async fn icon_for(
            &self,
            url: &str,
            headers: Option<&BTreeMap<String, String>>,
        ) -> Option<String> {
            let now = now_ms();
            let key = format!(
                "{}\n{url}",
                if headers.is_none() {
                    "public"
                } else {
                    "signed-in"
                }
            );
            if let Some(cached) = self
                .icon_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
            {
                let ttl = if cached.icon.is_some() {
                    FOUND_TTL_MS
                } else {
                    MISSING_TTL_MS
                };
                if now - cached.at < ttl {
                    return cached.icon.clone();
                }
            }
            let destination = parse_credential_destination(url)?;
            let icon = self.lookup_icon(&destination, headers).await;
            self.insert_icon_cache(
                key,
                IconCacheEntry {
                    at: now,
                    icon: icon.clone(),
                },
            );
            icon
        }

        async fn icon_of(
            &self,
            server_name: &str,
            transport: &Value,
            holds: bool,
        ) -> Option<String> {
            if transport["type"] != "http" {
                return None;
            }
            let url = transport["url"].as_str()?;
            let headers = if holds {
                self.access_token(server_name, transport)
                    .await
                    .map(|token| {
                        let mut hdrs = mcp_server_variable_record(&transport["headers"]);
                        hdrs.retain(|k, _| !k.eq_ignore_ascii_case("authorization"));
                        hdrs.insert("authorization".into(), format!("Bearer {token}"));
                        hdrs
                    })
            } else {
                None
            };
            self.icon_for(url, headers.as_ref()).await
        }

        // ── Environment Servers & Gateway RPCs ──────────────────────

        fn expand_transport(&self, transport: &Value) -> Value {
            let lookup = |name: &str| std::env::var(name).ok();
            expand_server_environment_references(transport, &lookup)
                .unwrap_or_else(|| transport.clone())
        }

        fn environment_servers(&self, state: &AppState) -> Result<EnvironmentServers, Value> {
            let tools = state.settings.mcp_tools_settings().map_err(|e| {
                json!({
                    "_tag": "ServerSettingsError",
                    "settingsPath": state.paths.settings,
                    "operation": "read-file",
                    "cause": { "name": "Error", "message": e.to_string() },
                })
            })?;
            let enabled = tools["mcpGatewayEnabled"].as_bool().unwrap_or(false);
            let mut servers: Vec<EnvironmentServerEntry> = tools["mcpServers"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(name, config)| {
                    let switched_on = config["enabled"].as_bool().unwrap_or(true);
                    let saved_transport = config["transport"].clone();
                    let summary = mcp_server_transport_summary(&saved_transport);
                    let expanded = self.expand_transport(&saved_transport);
                    (name.clone(), expanded, switched_on, summary)
                })
                .collect();
            servers.sort_by(|a, b| a.0.cmp(&b.0));
            Ok((enabled, servers))
        }

        fn project_uses(&self, current_tools: &Value, name: &str, transport: &Value) -> bool {
            if transport["type"] != "http" {
                return false;
            }
            let target = self.expand_transport(transport);
            let Some(target_url) = target["url"].as_str() else {
                return false;
            };
            for overrides in current_tools["projectSettingsOverrides"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(_, v)| v)
            {
                let Some(own) = overrides
                    .get("mcpServers")
                    .and_then(|m| m.get(name))
                    .and_then(|e| e.get("transport"))
                else {
                    continue;
                };
                if own["type"] != "http" {
                    continue;
                }
                let expanded = self.expand_transport(own);
                if expanded["url"].as_str() == Some(target_url) && self.holds_token(name, &expanded)
                {
                    return true;
                }
            }
            false
        }

        fn same_address(&self, left: &Value, right: &Value) -> bool {
            if left["type"] != "http" || right["type"] != "http" {
                return false;
            }
            if left["url"] == right["url"] {
                return true;
            }
            let a = self.expand_transport(left);
            let b = self.expand_transport(right);
            a["type"] == "http" && b["type"] == "http" && a["url"] == b["url"]
        }

        /// Saves one of the environment's servers for `t3_mcp_server_update` (matching `McpSignIn.saveServer`).
        pub(crate) async fn save_server(
            &self,
            state: &Arc<AppState>,
            thread_id: Option<&str>,
            name: &str,
            config: Option<&Value>,
        ) -> Result<Value, (&'static str, String)> {
            let before = state.settings.mcp_tools_settings().ok().and_then(|tools| {
                tools["mcpServers"]
                    .get(name)
                    .and_then(|entry| entry.get("transport"))
                    .cloned()
            });
            let result = self.save_server_with(&state.settings, name, config).await;
            if result.is_ok() {
                let after = config.and_then(|entry| entry.get("transport"));
                let changed = match (&before, after) {
                    (Some(before), Some(after)) => !self.same_address(before, after),
                    (Some(_), None) => true,
                    _ => false,
                };
                if changed {
                    state.relay.server_changed(name);
                }
                self.announce_requested_sign_in(state, thread_id, name, after)
                    .await;
            }
            result
        }

        /// The reference's `serverSaved` notice: a server an agent just added
        /// that expects OAuth but has no usable grant asks the agent's thread
        /// to sign in.
        pub(crate) async fn announce_requested_sign_in(
            &self,
            state: &Arc<AppState>,
            thread_id: Option<&str>,
            name: &str,
            saved_transport: Option<&Value>,
        ) {
            let Some(thread_id) = thread_id else {
                return;
            };
            let Some(saved_transport) =
                saved_transport.filter(|transport| transport["type"] == "http")
            else {
                return;
            };
            let Some(saved_url) = saved_transport["url"].as_str() else {
                return;
            };
            let Ok(tools) = state.settings.mcp_tools_settings() else {
                return;
            };
            if tools["mcpGatewayEnabled"].as_bool() != Some(true) {
                return;
            }
            state.load_whole([thread_id.to_owned()]).await;
            let (project_id, overrides) = {
                let store = state.store.read().await;
                let Some(thread) = store
                    .threads
                    .get(thread_id)
                    .filter(|thread| thread.stored_row()["deletedAt"].is_null())
                else {
                    return;
                };
                let row = thread.stored_row();
                let project_id = if thread.project_id.is_empty() {
                    row["projectId"].as_str().unwrap_or_default().to_owned()
                } else {
                    thread.project_id.clone()
                };
                let overrides = row.get("toolOverrides").filter(|v| v.is_object()).cloned();
                (project_id, overrides)
            };
            let env_servers = tools.get("mcpServers").unwrap_or(&Value::Null);
            let project_mcp_overrides = tools
                .get("projectSettingsOverrides")
                .and_then(|projects| projects.get(&project_id))
                .and_then(|project| project.get("mcpServers"));
            let project_servers = merge_project_mcp_servers(env_servers, project_mcp_overrides);
            let (effective_servers, _) =
                apply_thread_tool_overrides(&project_servers, &[], overrides.as_ref());
            let Some(entry) = effective_servers.get(name) else {
                return;
            };
            if entry.get("transport").and_then(|t| t["url"].as_str()) != Some(saved_url) {
                return;
            }
            let lookup = |name: &str| std::env::var(name).ok();
            let Some(transport) = gateway_still_allows(true, entry, &lookup, None) else {
                return;
            };
            if transport["type"] != "http"
                || transport["url"]
                    .as_str()
                    .and_then(parse_credential_destination)
                    .is_none()
            {
                return;
            }
            if self.holds_token(name, &transport) {
                return;
            }
            let status =
                tokio::time::timeout(GATEWAY_STATUS_WAIT, self.oauth_status(name, &transport))
                    .await
                    .ok()
                    .flatten();
            if status == Some("signed-out") {
                crate::mcp_gateway::relay::announce_gateway_sign_in(state, thread_id, name, true)
                    .await;
            }
        }

        async fn save_server_with(
            &self,
            settings: &crate::settings::Settings,
            name: &str,
            config: Option<&Value>,
        ) -> Result<Value, (&'static str, String)> {
            settings
                .check_mcp_server_writable(None, name)
                .map_err(|err| {
                    let code = if err["operation"] == "write-managed-setting" {
                        "capability_denied"
                    } else {
                        "orchestration_error"
                    };
                    let msg = err["cause"]["message"]
                        .as_str()
                        .unwrap_or("The operation could not be completed.")
                        .to_owned();
                    (code, msg)
                })?;
            let current = settings.mcp_tools_settings().map_err(|_| {
                (
                    "orchestration_error",
                    "The operation could not be completed.".to_owned(),
                )
            })?;
            let previous = current["mcpServers"].get(name);
            let before = previous.and_then(|p| p.get("transport"));
            let after = config.and_then(|c| c.get("transport"));

            // beforeServerSaved: clear any leftover grant at a newly taken address.
            if let Some(after_t) = after.filter(|t| t["type"] == "http") {
                let unchanged = before.is_some_and(|b| self.same_address(b, after_t));
                if !unchanged && !self.project_uses(&current, name, after_t) {
                    let expanded = self.expand_transport(after_t);
                    if self.holds_token(name, &expanded) {
                        self.oauth_sign_out(name, &expanded).await.map_err(|e| {
                            (
                                "orchestration_error",
                                format!(
                                    "Couldn't clear an old sign-in for this address: {}",
                                    e.detail
                                ),
                            )
                        })?;
                    }
                }
            }

            let saved = settings
                .update_mcp_server_without_reconcile(None, name, config)
                .map_err(|err| {
                    let code = if err["operation"] == "write-managed-setting" {
                        "capability_denied"
                    } else {
                        "orchestration_error"
                    };
                    let msg = err["cause"]["message"]
                        .as_str()
                        .unwrap_or("The operation could not be completed.")
                        .to_owned();
                    (code, msg)
                })?;

            // serverSaved: sign out of old address if removed or changed.
            if let Some(before_t) = before.filter(|t| t["type"] == "http") {
                let changed = after.is_none_or(|a| !self.same_address(before_t, a));
                if changed {
                    if !self.project_uses(&current, name, before_t) {
                        let expanded = self.expand_transport(before_t);
                        self.oauth_sign_out(name, &expanded).await.map_err(|e| {
                            (
                                "orchestration_error",
                                format!(
                                    "Saved, but T3 Code couldn't sign out of the old address: {}",
                                    e.detail
                                ),
                            )
                        })?;
                    }
                    self.server_changed(name);
                }
            }

            Ok(saved)
        }

        pub(crate) async fn rpc_gateway_servers(&self, state: &AppState) -> Reply {
            let (enabled, servers) = match self.environment_servers(state) {
                Ok(v) => v,
                Err(error) => return Reply::Failure(json!({ "_tag": "Fail", "error": error })),
            };
            let listed: Vec<Value> = futures_util::stream::iter(servers)
                .map(|(name, transport, switched_on, summary)| async move {
                    let unavailable = unavailable_reason(enabled, switched_on, &transport);
                    let holds = transport["type"] == "http" && self.holds_token(&name, &transport);
                    let sign_in = if holds {
                        Some("signed-in")
                    } else if matches!(unavailable, Some("runs-locally" | "insecure-address")) {
                        None
                    } else {
                        match tokio::time::timeout(
                            GATEWAY_STATUS_WAIT,
                            self.oauth_status(&name, &transport),
                        )
                        .await
                        {
                            Ok(status) => status,
                            Err(_) => Some("unreachable"),
                        }
                    };
                    let icon = self.icon_of(&name, &transport, holds).await;
                    let still_holds = if holds {
                        self.holds_token(&name, &transport)
                    } else {
                        false
                    };
                    let final_sign_in = match sign_in {
                        Some("signed-in") if still_holds => "signed-in",
                        Some("signed-in") => "signed-out",
                        Some("signed-out") => "signed-out",
                        Some("unreachable") => "unreachable",
                        _ => "no-sign-in",
                    };
                    let mut entry = Map::new();
                    entry.insert("name".into(), json!(name));
                    entry.insert("summary".into(), json!(summary));
                    if let Some(icon) = icon {
                        entry.insert("icon".into(), json!(icon));
                    }
                    if let Some(reason) = unavailable {
                        entry.insert("unavailable".into(), json!(reason));
                    }
                    entry.insert("signIn".into(), json!(final_sign_in));
                    Value::Object(entry)
                })
                .buffered(4)
                .collect()
                .await;
            Reply::Success(json!({ "enabled": enabled, "servers": listed }))
        }

        pub(crate) async fn rpc_gateway_server_icons(&self, state: &AppState) -> Reply {
            let (_, servers) = match self.environment_servers(state) {
                Ok(v) => v,
                Err(error) => return Reply::Failure(json!({ "_tag": "Fail", "error": error })),
            };
            let found: Vec<Option<(String, String)>> = futures_util::stream::iter(servers)
                .map(|(name, transport, _, _)| async move {
                    let holds = transport["type"] == "http" && self.holds_token(&name, &transport);
                    let icon = self.icon_of(&name, &transport, holds).await?;
                    Some((name, icon))
                })
                .buffered(4)
                .collect()
                .await;
            let mut icons = Map::new();
            for item in found.into_iter().flatten() {
                icons.insert(item.0, json!(item.1));
            }
            Reply::Success(json!({ "icons": icons }))
        }

        fn gateway_server(&self, state: &AppState, name: &str) -> Result<Value, Reply> {
            let (enabled, servers) = self
                .environment_servers(state)
                .map_err(|_| sign_in_fail(name, "Couldn't read this environment's settings."))?;
            let Some((_, transport, switched_on, _)) =
                servers.into_iter().find(|(n, _, _, _)| n == name)
            else {
                return Err(sign_in_fail(
                    name,
                    format!("{name} isn't one of this environment's servers."),
                ));
            };
            match unavailable_reason(enabled, switched_on, &transport) {
                None => Ok(transport),
                Some("labs-off") => Err(sign_in_fail(
                    name,
                    "Turn on Labs → MCP gateway to sign servers in here.",
                )),
                Some(_) => Err(sign_in_fail(
                    name,
                    format!("T3 Code can't sign {name} in for the gateway."),
                )),
            }
        }

        pub(crate) async fn rpc_gateway_sign_in_start(
            &self,
            state: &AppState,
            params: &Value,
        ) -> Reply {
            let server =
                crate::settings::schema::trim(params["server"].as_str().unwrap_or_default());
            self.clear_attempt(&settings_attempt_key(server));
            let transport = match self.gateway_server(state, server) {
                Ok(t) => t,
                Err(reply) => return reply,
            };
            match self.oauth_start(server, &transport, None).await {
                Ok(authorization_url) => {
                    Reply::Success(json!({ "authorizationUrl": authorization_url }))
                }
                Err(err) => Reply::Failure(json!({ "_tag": "Fail", "error": err.to_rpc_error() })),
            }
        }

        pub(crate) async fn rpc_gateway_sign_in_complete(
            &self,
            state: &Arc<AppState>,
            params: &Value,
        ) -> Reply {
            let server =
                crate::settings::schema::trim(params["server"].as_str().unwrap_or_default());
            let callback_url =
                crate::settings::schema::trim(params["callbackUrl"].as_str().unwrap_or_default());
            let attempt_key = settings_attempt_key(server);
            let transport = match self.gateway_server(state, server) {
                Ok(t) => t,
                Err(reply) => {
                    self.clear_attempt(&attempt_key);
                    return reply;
                }
            };
            let claimed =
                match self.claim_attempt(&attempt_key, server, &transport, callback_url, None) {
                    Ok(claimed) => claimed,
                    Err(err) => return sign_in_fail(server, err.detail),
                };
            let grant = match self.exchange_claim(server, &claimed).await {
                Ok(grant) => grant,
                Err(err) => {
                    self.abandon_claim(&claimed);
                    return sign_in_fail(server, err.detail);
                }
            };
            // Policy or configuration may have changed during the exchange.
            let still_valid = match self.gateway_server(state, server) {
                Ok(current) => same_gateway_transport(&current, &claimed.transport),
                Err(_) => false,
            };
            if !still_valid {
                self.abandon_claim(&claimed);
                return sign_in_fail(server, format!("Start the sign-in to {server} again."));
            }
            match self.save_claim(server, &claimed, &grant).await {
                Ok(()) => {
                    self.server_changed(server);
                    connect_signed_in_for_settings(state, server).await;
                    Reply::Success(json!({
                        "signedInAt": crate::auth_service::iso(now_ms()),
                    }))
                }
                Err(err) => sign_in_fail(server, err.detail),
            }
        }

        pub(crate) async fn rpc_gateway_sign_out(&self, state: &AppState, params: &Value) -> Reply {
            let server =
                crate::settings::schema::trim(params["server"].as_str().unwrap_or_default());
            let (_, servers) = match self.environment_servers(state) {
                Ok(v) => v,
                Err(_) => {
                    return sign_in_fail(server, "Couldn't read this environment's settings.")
                }
            };
            let has_env = servers.iter().any(|(n, _, _, _)| n == server);
            let has_project = state
                .settings
                .mcp_tools_settings()
                .ok()
                .and_then(|tools| tools["projectSettingsOverrides"].as_object().cloned())
                .is_some_and(|projects| {
                    projects.values().any(|project| {
                        project
                            .get("mcpServers")
                            .and_then(|servers| servers.get(server))
                            .is_some()
                    })
                });
            if !has_env && !has_project {
                return sign_in_fail(
                    server,
                    format!("{server} isn't one of this environment's servers."),
                );
            }
            match self.sign_out_server(state, server).await {
                Ok(()) => {
                    self.server_changed(server);
                    state.relay.server_changed(server);
                    Reply::Success(Value::Null)
                }
                Err(err) => Reply::Failure(json!({ "_tag": "Fail", "error": err.to_rpc_error() })),
            }
        }

        async fn gateway_target(
            &self,
            state: &AppState,
            thread_id: &str,
            provider_thread_id: &str,
            server: &str,
            expected_transport: Option<&Value>,
        ) -> Option<Value> {
            let tools_settings = state.settings.mcp_tools_settings().ok()?;
            let gateway_enabled = tools_settings["mcpGatewayEnabled"]
                .as_bool()
                .unwrap_or(false);
            if !gateway_enabled {
                return None;
            }
            state.load_whole([thread_id.to_owned()]).await;
            let (project_id, overrides, has_provider_thread) = {
                let store = state.store.read().await;
                let thread = store
                    .threads
                    .get(thread_id)
                    .filter(|t| t.stored_row()["deletedAt"].is_null())?;
                let projection = thread.projection();
                let has_provider_thread =
                    projection["providerThreads"]
                        .as_array()
                        .is_some_and(|entries| {
                            entries.iter().any(|entry| {
                                entry["id"].as_str() == Some(provider_thread_id)
                                    && entry["appThreadId"]
                                        .as_str()
                                        .is_none_or(|app| app == thread_id)
                            })
                        });
                let row = thread.stored_row();
                let project_id = if thread.project_id.is_empty() {
                    row["projectId"].as_str().unwrap_or_default().to_owned()
                } else {
                    thread.project_id.clone()
                };
                let overrides = row.get("toolOverrides").filter(|v| v.is_object()).cloned();
                (project_id, overrides, has_provider_thread)
            };
            if !has_provider_thread {
                return None;
            }
            let env_servers = tools_settings.get("mcpServers").unwrap_or(&Value::Null);
            let project_mcp_overrides = tools_settings
                .get("projectSettingsOverrides")
                .and_then(|m| m.get(&project_id))
                .and_then(|project| project.get("mcpServers"));
            let project_servers = merge_project_mcp_servers(env_servers, project_mcp_overrides);
            let (effective_servers, _) =
                apply_thread_tool_overrides(&project_servers, &[], overrides.as_ref());
            let entry = effective_servers.get(server)?;
            let lookup = |name: &str| std::env::var(name).ok();
            gateway_still_allows(gateway_enabled, entry, &lookup, expected_transport)
        }

        /// The reply for one agent-native start of `owner`'s server on the
        /// thread's surface. `started_in` is the live session the start ran in,
        /// captured before it was awaited: an authorization address is reported
        /// only once ownership of its callback is recorded in that exact
        /// session, and a start that answered `AlreadySignedIn` owns no flow to
        /// complete. `gateway_detail` is the line of a T3 gateway start this one
        /// fell back from, and answers instead when the agent's sign-in cannot
        /// run either.
        async fn native_start_reply(
            &self,
            state: &Arc<AppState>,
            owner: &ThreadSignInKey,
            started_in: &NativeSessionState,
            gateway_detail: Option<String>,
            started: Result<
                crate::provider_mcp_sign_in::SignInStart,
                crate::provider_mcp_sign_in::SignInFailure,
            >,
        ) -> Reply {
            let ThreadSignInKey { server, .. } = owner;
            let gateway =
                |native: &str| gateway_detail.clone().unwrap_or_else(|| native.to_owned());
            match started {
                Ok(crate::provider_mcp_sign_in::SignInStart::AuthorizationUrl(url)) => {
                    let recorded = match started_in {
                        NativeSessionState::Live(session) => {
                            self.begin_agent_attempt(state, owner, session, &url).await
                        }
                        _ => false,
                    };
                    if !recorded {
                        // An address whose callback T3 could not bind would send
                        // the browser to approve a flow no completion can reach.
                        return sign_in_fail(
                            server,
                            gateway(match started_in {
                                NativeSessionState::Unsupported => UNSUPPORTED_AGENT_SIGN_IN_DETAIL,
                                _ => SESSION_ENDED_DETAIL,
                            }),
                        );
                    }
                    Reply::Success(json!({
                        "authorizationUrl": url,
                        "signedInAt": Value::Null,
                    }))
                }
                // Already connected: no flow began, so there is nothing to complete.
                Ok(crate::provider_mcp_sign_in::SignInStart::AlreadySignedIn) => {
                    Reply::Success(json!({
                        "authorizationUrl": Value::Null,
                        "signedInAt": crate::auth_service::iso(now_ms()),
                    }))
                }
                Err(crate::provider_mcp_sign_in::SignInFailure::Ended) => {
                    sign_in_fail(server, gateway(SESSION_ENDED_DETAIL))
                }
                Err(crate::provider_mcp_sign_in::SignInFailure::Unsupported) => {
                    sign_in_fail(server, gateway(UNSUPPORTED_AGENT_SIGN_IN_DETAIL))
                }
                Err(crate::provider_mcp_sign_in::SignInFailure::Refused(detail)) => {
                    sign_in_fail(server, gateway(&detail))
                }
            }
        }

        pub(crate) async fn rpc_provider_mcp_sign_in_start(
            &self,
            state: &Arc<AppState>,
            params: &Value,
        ) -> Reply {
            let thread_id =
                crate::settings::schema::trim(params["threadId"].as_str().unwrap_or_default());
            let provider_thread_id = crate::settings::schema::trim(
                params["providerThreadId"].as_str().unwrap_or_default(),
            );
            let server =
                crate::settings::schema::trim(params["server"].as_str().unwrap_or_default());
            let owner = ThreadSignInKey {
                thread_id: thread_id.to_owned(),
                provider_thread_id: provider_thread_id.to_owned(),
                server: server.to_owned(),
            };
            let attempt_key = thread_attempt_key(&owner);
            self.clear_attempt(&attempt_key);

            // T3 signs the server in through its gateway when it can. Untrusted
            // destinations never fall back; any other gateway failure leaves the
            // agent's own sign-in to answer, keeping that line when it cannot.
            let mut gateway_detail = None;
            if let Some(transport) = self
                .gateway_target(state, thread_id, provider_thread_id, server, None)
                .await
            {
                match self
                    .oauth_start(server, &transport, Some(owner.clone()))
                    .await
                {
                    Ok(authorization_url) => {
                        return Reply::Success(json!({
                            "authorizationUrl": authorization_url,
                            "signedInAt": Value::Null,
                        }));
                    }
                    Err(err) if err.untrusted => return sign_in_fail(server, err.detail),
                    Err(err) => gateway_detail = Some(err.detail),
                }
            }

            // Gateway-disabled threads may still have a lazy projection here.
            state.load_whole([thread_id.to_owned()]).await;
            // The live session the agent's own start runs in, captured before it
            // is awaited: only a callback bound to this exact session can reach it.
            let started_in = {
                let store = state.store.read().await;
                native_session_state(&store, thread_id, provider_thread_id)
            };
            let started =
                crate::provider_mcp_sign_in::start(state, thread_id, provider_thread_id, server)
                    .await;
            self.native_start_reply(state, &owner, &started_in, gateway_detail, started)
                .await
        }

        pub(crate) async fn rpc_provider_mcp_sign_in_complete(
            &self,
            state: &Arc<AppState>,
            params: &Value,
        ) -> Reply {
            let thread_id =
                crate::settings::schema::trim(params["threadId"].as_str().unwrap_or_default());
            let provider_thread_id = crate::settings::schema::trim(
                params["providerThreadId"].as_str().unwrap_or_default(),
            );
            let server =
                crate::settings::schema::trim(params["server"].as_str().unwrap_or_default());
            let callback_url =
                crate::settings::schema::trim(params["callbackUrl"].as_str().unwrap_or_default());
            let owner = ThreadSignInKey {
                thread_id: thread_id.to_owned(),
                provider_thread_id: provider_thread_id.to_owned(),
                server: server.to_owned(),
            };
            let attempt_key = thread_attempt_key(&owner);
            state.load_whole([thread_id.to_owned()]).await;
            let (started, gateway_owned, agent_owned) = {
                let mut sign_in = self.sign_in.lock().unwrap_or_else(|e| e.into_inner());
                sign_in.expire_attempts(now_ms());
                let started = sign_in
                    .pending
                    .get(&attempt_key)
                    .filter(|attempt| attempt.server == server)
                    .map(|attempt| (attempt.transport.clone(), attempt.attempt_id));
                let gateway_owned = started.is_some()
                    || sign_in
                        .gateway_owners
                        .get(&attempt_key)
                        .is_some_and(|owner| owner.server == server);
                let agent_owned = sign_in
                    .agent_owners
                    .get(&attempt_key)
                    .filter(|owner| owner.server == server)
                    .cloned();
                (started, gateway_owned, agent_owned)
            };

            if gateway_owned {
                let Some((started_transport, attempt_id)) = started else {
                    // The owner was fixed at a T3 start; a consumed or failed
                    // callback never falls back to the agent's own sign-in.
                    return sign_in_fail(server, format!("Start the sign-in to {server} again."));
                };
                let Some(current_transport) = self
                    .gateway_target(
                        state,
                        thread_id,
                        provider_thread_id,
                        server,
                        Some(&started_transport),
                    )
                    .await
                else {
                    self.clear_attempt_id(&attempt_key, attempt_id);
                    return sign_in_fail(server, format!("Start the sign-in to {server} again."));
                };
                let claimed = match self.claim_attempt(
                    &attempt_key,
                    server,
                    &current_transport,
                    callback_url,
                    Some(attempt_id),
                ) {
                    Ok(claimed) => claimed,
                    Err(err) => return sign_in_fail(server, err.detail),
                };
                let grant = match self.exchange_claim(server, &claimed).await {
                    Ok(grant) => grant,
                    Err(err) => {
                        self.abandon_claim(&claimed);
                        return sign_in_fail(server, err.detail);
                    }
                };
                // The gateway policy or the thread's effective server may have
                // changed while the token exchange was in flight.
                let still_valid = self
                    .gateway_target(
                        state,
                        thread_id,
                        provider_thread_id,
                        server,
                        Some(&started_transport),
                    )
                    .await
                    .is_some_and(|current| same_gateway_transport(&current, &claimed.transport));
                if !still_valid {
                    self.abandon_claim(&claimed);
                    self.clear_attempt_id(&attempt_key, attempt_id);
                    return sign_in_fail(server, format!("Start the sign-in to {server} again."));
                }
                return match self.save_claim(server, &claimed, &grant).await {
                    Ok(()) => {
                        self.clear_attempt_id(&attempt_key, attempt_id);
                        self.server_changed(server);
                        let reconnect =
                            connect_signed_in_thread(state, thread_id, provider_thread_id, server)
                                .await;
                        match reconnect {
                            Ok(()) => Reply::Success(json!({
                                "signedInAt": crate::auth_service::iso(now_ms()),
                            })),
                            Err(detail) => sign_in_fail(server, detail),
                        }
                    }
                    Err(err) => sign_in_fail(server, err.detail),
                };
            }

            if let Some(agent) = agent_owned {
                let session_state = {
                    let store = state.store.read().await;
                    native_session_state(&store, thread_id, provider_thread_id)
                };
                match session_state {
                    NativeSessionState::Ended => {
                        self.clear_agent_attempt_id(&attempt_key, agent.attempt_id);
                        return sign_in_fail(server, SESSION_ENDED_DETAIL);
                    }
                    NativeSessionState::Unsupported => {
                        return sign_in_fail(server, UNSUPPORTED_AGENT_SIGN_IN_DETAIL);
                    }
                    NativeSessionState::Live(current) => {
                        if current != agent.session {
                            self.clear_agent_attempt_id(&attempt_key, agent.attempt_id);
                            return sign_in_fail(server, SESSION_ENDED_DETAIL);
                        }
                    }
                }
                if !agent.flow.matches(callback_url) {
                    return sign_in_fail(
                        server,
                        "That address isn't from this sign-in. Paste the address your browser went to after you approved.",
                    );
                }
                return match crate::provider_mcp_sign_in::complete(
                    state,
                    thread_id,
                    provider_thread_id,
                    server,
                    callback_url,
                )
                .await
                {
                    Ok(()) => {
                        if !self.clear_agent_attempt_id(&attempt_key, agent.attempt_id) {
                            sign_in_fail(server, format!("Start the sign-in to {server} again."))
                        } else {
                            Reply::Success(json!({
                                "signedInAt": crate::auth_service::iso(now_ms()),
                            }))
                        }
                    }
                    Err(crate::provider_mcp_sign_in::SignInFailure::Ended) => {
                        self.clear_agent_attempt_id(&attempt_key, agent.attempt_id);
                        sign_in_fail(server, SESSION_ENDED_DETAIL)
                    }
                    Err(crate::provider_mcp_sign_in::SignInFailure::Unsupported) => {
                        sign_in_fail(server, UNSUPPORTED_AGENT_SIGN_IN_DETAIL)
                    }
                    Err(crate::provider_mcp_sign_in::SignInFailure::Refused(detail)) => {
                        sign_in_fail(server, detail)
                    }
                };
            }

            // No live ownership: never infer a native completion from a missing,
            // expired, replaced or consumed gateway owner.
            let session_state = {
                let store = state.store.read().await;
                native_session_state(&store, thread_id, provider_thread_id)
            };
            match session_state {
                NativeSessionState::Ended => sign_in_fail(server, SESSION_ENDED_DETAIL),
                NativeSessionState::Unsupported => {
                    sign_in_fail(server, UNSUPPORTED_AGENT_SIGN_IN_DETAIL)
                }
                NativeSessionState::Live(_) => {
                    sign_in_fail(server, format!("Start the sign-in to {server} again."))
                }
            }
        }

        pub(crate) async fn rpc_tools_list(&self, state: &Arc<AppState>, params: &Value) -> Reply {
            let thread_id = params
                .get("threadId")
                .and_then(Value::as_str)
                .map(crate::settings::schema::trim)
                .filter(|s| !s.is_empty());
            let explicit_project_id = params
                .get("projectId")
                .and_then(Value::as_str)
                .map(crate::settings::schema::trim)
                .filter(|s| !s.is_empty());

            let (project_id, overrides, cwd) = {
                let store = state.store.read().await;
                if let Some(tid) = thread_id {
                    let Some(thread) = store
                        .threads
                        .get(tid)
                        .filter(|t| t.stored_row()["deletedAt"].is_null())
                    else {
                        return Reply::Failure(json!({
                            "_tag": "Fail",
                            "error": {
                                "_tag": "AgentToolsListError",
                                "message": format!("Couldn't read thread {tid}."),
                            }
                        }));
                    };
                    let row = thread.stored_row();
                    let project_id = Some(thread.project_id.clone());
                    let overrides = row.get("toolOverrides").filter(|v| v.is_object()).cloned();
                    let cwd = row["worktreePath"].as_str().map(str::to_owned).or_else(|| {
                        store
                            .project_rows
                            .get(&thread.project_id)
                            .filter(|p| p["deletedAt"].is_null())
                            .and_then(|p| p["workspaceRoot"].as_str())
                            .map(str::to_owned)
                    });
                    (project_id, overrides, cwd)
                } else {
                    let project_id = explicit_project_id.map(str::to_owned);
                    let cwd = project_id.as_deref().and_then(|pid| {
                        store
                            .project_rows
                            .get(pid)
                            .filter(|p| p["deletedAt"].is_null())
                            .and_then(|p| p["workspaceRoot"].as_str())
                            .map(str::to_owned)
                    });
                    (project_id, None, cwd)
                }
            };

            if let Some(cwd_path) = &cwd {
                if let Ok(settings) = state.settings.internal() {
                    let ids = crate::provider_status::instance_ids(state, &settings);
                    let scans = ids.into_iter().map(|id| {
                        let state = state.clone();
                        let cwd_path = cwd_path.clone();
                        async move {
                            crate::provider_status::refresh_workspace_snapshot(
                                &state, &id, &cwd_path, false,
                            )
                            .await;
                        }
                    });
                    futures_util::future::join_all(scans).await;
                }
            }

            let tools_settings = match state.settings.mcp_tools_settings() {
                Ok(v) => v,
                Err(e) => {
                    return Reply::Failure(json!({
                        "_tag": "Fail",
                        "error": {
                            "_tag": "ServerSettingsError",
                            "settingsPath": state.paths.settings,
                            "operation": "read-file",
                            "cause": { "name": "Error", "message": e.to_string() },
                        }
                    }));
                }
            };
            let settings = state.settings.internal().unwrap_or_default();
            let providers = crate::server_config::providers::list(state, &settings, &Value::Null)
                .as_array()
                .cloned()
                .unwrap_or_default();
            Reply::Success(list_agent_tools(
                &tools_settings,
                project_id.as_deref(),
                overrides.as_ref(),
                &providers,
                cwd.as_deref(),
            ))
        }

        pub(crate) async fn rpc_tools_agent_mcp_servers(&self) -> Reply {
            let home = std::env::var_os("HOME")
                .or_else(|| std::env::var_os("USERPROFILE"))
                .map(PathBuf::from)
                .unwrap_or_default();
            let env_map: HashMap<String, String> = std::env::vars().collect();
            let servers = self
                .list_agent_mcp_servers_from(&home, &env_map, true)
                .await;
            Reply::Success(json!({ "servers": servers }))
        }

        pub(crate) async fn list_agent_mcp_servers_from(
            &self,
            home: &Path,
            env: &HashMap<String, String>,
            fetch_icons: bool,
        ) -> Vec<Value> {
            let dir = |var: &str, fallback: &str| -> PathBuf {
                match env.get(var).map(|s| s.trim()).filter(|s| !s.is_empty()) {
                    Some(v) => PathBuf::from(v),
                    None if fallback.is_empty() => home.to_path_buf(),
                    None => home.join(fallback),
                }
            };
            let home_str = home.to_string_lossy().into_owned();
            let tilde = |file: &str| -> String {
                if !home_str.is_empty()
                    && (file == home_str || file.starts_with(&format!("{home_str}/")))
                {
                    format!("~{}", &file[home_str.len()..])
                } else {
                    file.to_owned()
                }
            };
            let configs: Vec<AgentConfigSource<'_>> = vec![
                (
                    "Claude",
                    "claudeAgent",
                    dir("CLAUDE_CONFIG_DIR", "").join(".claude.json"),
                    parse_claude_json,
                ),
                (
                    "Codex",
                    "codex",
                    dir("CODEX_HOME", ".codex").join("config.toml"),
                    parse_codex_toml,
                ),
                (
                    "Grok Build",
                    "cursor",
                    dir("CURSOR_CONFIG_DIR", ".cursor").join("mcp.json"),
                    parse_mcp_servers_json,
                ),
                (
                    "Kiro",
                    "kiro",
                    home.join(".kiro").join("settings").join("mcp.json"),
                    parse_mcp_servers_json,
                ),
                (
                    "Antigravity",
                    "antigravity",
                    home.join(".gemini")
                        .join("antigravity")
                        .join("mcp_config.json"),
                    parse_mcp_servers_json,
                ),
                (
                    "fx",
                    "fx",
                    dir("FX_HOME", ".fx").join("mcp.json"),
                    parse_mcp_servers_json,
                ),
            ];

            struct MergedEntry {
                server: FoundMcpServer,
                sources: Vec<Value>,
            }
            let mut order: Vec<String> = Vec::new();
            let mut merged: HashMap<String, MergedEntry> = HashMap::new();

            let owned_configs: Vec<OwnedAgentConfigSource> = configs
                .into_iter()
                .map(|(agent, driver, path, parse)| {
                    (agent.to_owned(), driver.to_owned(), path, parse)
                })
                .collect();
            let loaded_files = tokio::task::spawn_blocking(move || {
                owned_configs
                    .into_iter()
                    .filter_map(|(agent, driver, path, parse)| {
                        let text = read_regular_config_file(&path)?;
                        Some((agent, driver, path, parse, text))
                    })
                    .collect::<Vec<_>>()
            })
            .await
            .unwrap_or_default();

            for (agent, driver, path, parse, text) in loaded_files {
                let file_display = tilde(&path.to_string_lossy());
                for found in parse(&text) {
                    let mut source = json!({
                        "agent": agent,
                        "driver": driver,
                        "file": file_display,
                    });
                    if let Some(proj) = &found.project {
                        source["project"] = json!(tilde(proj));
                    }
                    if found.disabled {
                        source["disabled"] = json!(true);
                    }
                    let key = same_server_key(&found);
                    if let Some(existing) = merged.get_mut(&key) {
                        existing.sources.push(source);
                        for setting in found.dropped {
                            if !existing.server.dropped.contains(&setting) {
                                existing.server.dropped.push(setting);
                            }
                        }
                    } else {
                        order.push(key.clone());
                        merged.insert(
                            key,
                            MergedEntry {
                                server: found,
                                sources: vec![source],
                            },
                        );
                    }
                }
            }

            let items: Vec<Value> = order
                .into_iter()
                .filter_map(|k| merged.remove(&k))
                .map(|entry| {
                    let mut obj = Map::new();
                    obj.insert("name".into(), json!(entry.server.name));
                    if let Some(transport) = entry.server.transport {
                        obj.insert("transport".into(), transport);
                    }
                    if let Some(unsupported) = entry.server.unsupported {
                        obj.insert("unsupported".into(), json!(unsupported));
                    }
                    obj.insert("valuesToEnter".into(), json!(entry.server.values_to_enter));
                    obj.insert("dropped".into(), json!(entry.server.dropped));
                    obj.insert("sources".into(), json!(entry.sources));
                    Value::Object(obj)
                })
                .collect();

            if !fetch_icons {
                return items;
            }
            futures_util::stream::iter(items)
                .map(|mut server| async move {
                    let url = (server["transport"]["type"] == "http")
                        .then(|| server["transport"]["url"].as_str().map(str::to_owned))
                        .flatten();
                    if let Some(url) = url {
                        if let Some(icon) = self.icon_for(&url, None).await {
                            server["icon"] = json!(icon);
                        }
                    }
                    server
                })
                .buffered(4)
                .collect()
                .await
        }
    }

    fn expand_mcp_transport(transport: &Value) -> Value {
        let lookup = |name: &str| std::env::var(name).ok();
        expand_server_environment_references(transport, &lookup)
            .unwrap_or_else(|| transport.clone())
    }

    fn configured_http_servers(tools: &Value) -> Vec<(String, String, Value)> {
        let mut servers = Vec::new();
        let mut push = |scope: &str, map: Option<&Value>| {
            for (name, entry) in map.and_then(Value::as_object).into_iter().flatten() {
                let Some(transport) = entry.get("transport").filter(|t| t["type"] == "http") else {
                    continue;
                };
                let expanded = expand_mcp_transport(transport);
                if expanded["url"].as_str().is_some_and(|u| !u.is_empty()) {
                    servers.push((scope.to_owned(), name.clone(), expanded));
                }
            }
        };
        push("env", tools.get("mcpServers"));
        for (project_id, overrides) in tools["projectSettingsOverrides"]
            .as_object()
            .into_iter()
            .flatten()
        {
            push(
                &format!("project:{project_id}"),
                overrides.get("mcpServers"),
            );
        }
        servers
    }

    fn raw_grant_for(
        documents: &Arc<dyn DocumentStore>,
        secrets_dir: &Path,
        key: &str,
    ) -> Option<StoredToken> {
        for inner in gateway_instances_for(secrets_dir) {
            if let Some(token) = inner.raw_token(key) {
                return Some(token);
            }
        }
        let bytes = documents
            .read_optional(&secrets_dir.join(format!("{key}.bin")))
            .ok()??;
        serde_json::from_slice::<StoredToken>(&bytes).ok()
    }

    fn transport_can_use_grant(transport: &Value, token: &StoredToken) -> bool {
        transport["url"].as_str() == Some(token.url.as_str())
            && grant_matches(
                transport,
                token.configured_client,
                &token.client_id,
                &token.issuer,
                &token.token_endpoint,
            )
    }

    fn revoke_grant_everywhere(
        documents: &Arc<dyn DocumentStore>,
        secrets_dir: &Path,
        key: &str,
    ) -> std::io::Result<()> {
        let instances = gateway_instances_for(secrets_dir);
        if instances.is_empty() {
            return match documents.remove(&secrets_dir.join(format!("{key}.bin"))) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e),
            };
        }
        for inner in instances {
            inner.revoke_grant_key(key)?;
        }
        Ok(())
    }

    /// Reconciles stored grants after any settings write that changes MCP
    /// servers (environment or project overrides), matching `saveServer`'s
    /// before/after cleanup for project entries too.
    pub(crate) fn cleanup_mcp_grants_after_settings_change(
        documents: &Arc<dyn DocumentStore>,
        secrets_dir: &Path,
        before_tools: &Value,
        after_tools: &Value,
    ) -> Result<(), String> {
        let before = configured_http_servers(before_tools);
        let after = configured_http_servers(after_tools);
        let url_of = |transport: &Value| transport["url"].as_str().map(str::to_owned);
        let same_address =
            |left: &Value, right: &Value| url_of(left).is_some() && url_of(left) == url_of(right);

        // An address newly taken by an entry that did not have it before must
        // not find a leftover grant for it unless another config still uses it.
        for (scope, name, transport) in &after {
            let previous = before.iter().find(|(s, n, _)| s == scope && n == name);
            if previous.is_some_and(|(_, _, old)| same_address(old, transport)) {
                continue;
            }
            let Some(url) = url_of(transport) else {
                continue;
            };
            let key = oauth_secret_key(name, &url);
            let Some(token) = raw_grant_for(documents, secrets_dir, &key) else {
                continue;
            };
            let used_before = before
                .iter()
                .any(|(_, n, t)| n == name && transport_can_use_grant(t, &token));
            if used_before {
                continue;
            }
            revoke_grant_everywhere(documents, secrets_dir, &key)
                .map_err(|_| format!("Couldn't clear an old sign-in for {name} at {url}."))?;
        }

        // An entry that was removed or changed signs out the address it left,
        // unless a remaining entry for that name can still use the grant.
        for (scope, name, old_transport) in &before {
            let current = after.iter().find(|(s, n, _)| s == scope && n == name);
            if current.is_some_and(|(_, _, transport)| same_address(old_transport, transport)) {
                continue;
            }
            let Some(url) = url_of(old_transport) else {
                continue;
            };
            let key = oauth_secret_key(name, &url);
            let token = raw_grant_for(documents, secrets_dir, &key);
            let still_used = match &token {
                Some(token) => after
                    .iter()
                    .any(|(_, n, t)| n == name && transport_can_use_grant(t, token)),
                None => after
                    .iter()
                    .any(|(_, n, t)| n == name && url_of(t).as_deref() == Some(url.as_str())),
            };
            if still_used {
                continue;
            }
            revoke_grant_everywhere(documents, secrets_dir, &key).map_err(|_| {
                format!(
                    "Saved, but T3 Code couldn't sign out of the old address for {name}: {url}."
                )
            })?;
        }
        Ok(())
    }

    fn projection_session_has_pending_background(projection: &Value, session_id: &str) -> bool {
        projection["providerThreads"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|provider_thread| {
                provider_thread["providerSessionId"].as_str() == Some(session_id)
                    && provider_thread["pendingBackgroundTasks"]
                        .as_array()
                        .is_some_and(|tasks| !tasks.is_empty())
            })
    }

    fn projection_session_is_busy(projection: &Value, session_id: &str) -> bool {
        projection["providerSessions"]
            .as_array()
            .and_then(|sessions| {
                sessions
                    .iter()
                    .find(|s| s["id"].as_str() == Some(session_id))
            })
            .is_some_and(|session| {
                matches!(session["status"].as_str(), Some("running" | "starting"))
            })
    }

    /// Detaches an idle live provider session so the next turn reopens it
    /// through the gateway. The idle check runs under the command mutation lock,
    /// together with the detach, so work that starts meanwhile keeps its
    /// session; busy or shared sessions are left running.
    async fn reopen_through_gateway(
        state: &Arc<AppState>,
        thread_id: &str,
        provider_thread_id: &str,
    ) {
        state.load_whole([thread_id.to_owned()]).await;
        let _guard = state.project_mutation_lock.lock().await;
        let should_detach = {
            let store = state.store.read().await;
            let Some(thread) = store
                .threads
                .get(thread_id)
                .filter(|t| t.stored_row()["deletedAt"].is_null())
            else {
                return;
            };
            let projection = thread.projection();
            if !super::projection_session_is_live(&projection, thread_id, provider_thread_id) {
                return;
            }
            if !thread.runs_a_detach_stops().is_empty()
                || super::projection_has_unfinished_work(&projection)
            {
                return;
            }
            let session_id = projection["providerThreads"]
                .as_array()
                .and_then(|entries| {
                    entries.iter().find(|entry| {
                        entry["id"].as_str() == Some(provider_thread_id)
                            && entry["appThreadId"]
                                .as_str()
                                .is_none_or(|app| app == thread_id)
                    })
                })
                .and_then(|entry| entry["providerSessionId"].as_str());
            if session_id.is_some_and(|sid| {
                projection_session_is_busy(&projection, sid)
                    || projection_session_has_pending_background(&projection, sid)
            }) {
                return;
            }
            if let Some(sid) = session_id {
                let others_working = store.threads.iter().any(|(other_id, other)| {
                    if other_id == thread_id || !other.stored_row()["deletedAt"].is_null() {
                        return false;
                    }
                    if !other.provider.session_live() && other.runs_a_detach_stops().is_empty() {
                        return false;
                    }
                    let other_proj = other.projection();
                    let shares_session =
                        other_proj["providerSessions"]
                            .as_array()
                            .is_some_and(|sessions| {
                                sessions.iter().any(|session| {
                                    session["id"].as_str() == Some(sid)
                                        && matches!(
                                            session["status"].as_str(),
                                            Some("ready" | "running" | "starting")
                                        )
                                })
                            });
                    shares_session
                        && (!other.runs_a_detach_stops().is_empty()
                            || super::projection_has_unfinished_work(&other_proj)
                            || projection_session_has_pending_background(&other_proj, sid))
                });
                if others_working {
                    return;
                }
            }
            true
        };
        if should_detach {
            let _ =
                crate::orchestration::detach_session(state, thread_id, "manual_shutdown", false)
                    .await;
        }
    }

    enum NativeReconnect {
        Reconnected,
        Reopen,
    }

    async fn native_mcp_sign_in_reconnect(
        state: &Arc<AppState>,
        thread_id: &str,
        provider_thread_id: &str,
        server: &str,
    ) -> Result<NativeReconnect, String> {
        match crate::provider_mcp_sign_in::reconnect(state, thread_id, provider_thread_id, server)
            .await
        {
            Ok(true) => Ok(NativeReconnect::Reconnected),
            Ok(false) => Ok(NativeReconnect::Reopen),
            Err(crate::provider_mcp_sign_in::SignInFailure::Ended)
            | Err(crate::provider_mcp_sign_in::SignInFailure::Unsupported) => {
                Ok(NativeReconnect::Reopen)
            }
            Err(crate::provider_mcp_sign_in::SignInFailure::Refused(detail)) => Err(detail),
        }
    }

    /// Reconnects or safely reopens one thread's session after a sign-in.
    async fn connect_signed_in_thread(
        state: &Arc<AppState>,
        thread_id: &str,
        provider_thread_id: &str,
        server: &str,
    ) -> Result<(), String> {
        state.load_whole([thread_id.to_owned()]).await;
        let (provider_instance_id, has_session) = {
            let store = state.store.read().await;
            let Some(thread) = store
                .threads
                .get(thread_id)
                .filter(|t| t.stored_row()["deletedAt"].is_null())
            else {
                return Ok(());
            };
            let projection = thread.projection();
            let Some(entry) = projection["providerThreads"]
                .as_array()
                .and_then(|entries| {
                    entries.iter().find(|entry| {
                        entry["id"].as_str() == Some(provider_thread_id)
                            && entry["appThreadId"]
                                .as_str()
                                .is_none_or(|app| app == thread_id)
                    })
                })
            else {
                return Ok(());
            };
            let instance = entry["providerInstanceId"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            // Presence of this provider session is a separate identity check
            // from the gateway's own credential (ThreadScope UUID); native
            // reconnect resolves the live provider session itself.
            let has_session = entry["providerSessionId"]
                .as_str()
                .is_some_and(|id| !id.is_empty());
            (instance, has_session)
        };
        if !has_session {
            return Ok(());
        }
        let routed_current = crate::mcp_gateway::relay::route_current_for(
            state,
            thread_id,
            &provider_instance_id,
            server,
        )
        .await;
        if !routed_current {
            reopen_through_gateway(state, thread_id, provider_thread_id).await;
            return Ok(());
        }
        // Native reconnect when the live agent supports it; otherwise fall
        // back to safely reopening an idle session.
        match native_mcp_sign_in_reconnect(state, thread_id, provider_thread_id, server).await {
            Ok(NativeReconnect::Reconnected) => Ok(()),
            Ok(NativeReconnect::Reopen) => {
                reopen_through_gateway(state, thread_id, provider_thread_id).await;
                Ok(())
            }
            Err(detail) => Err(detail),
        }
    }

    /// After a Settings sign-in completes, reconnects each live session whose
    /// current route offers the server, best effort per session.
    async fn connect_signed_in_for_settings(state: &Arc<AppState>, server: &str) {
        let threads = state.relay.threads_offering(server);
        for thread_id in threads {
            state.load_whole([thread_id.clone()]).await;
            let provider_threads: Vec<String> = {
                let store = state.store.read().await;
                let Some(thread) = store
                    .threads
                    .get(&thread_id)
                    .filter(|t| t.stored_row()["deletedAt"].is_null())
                else {
                    continue;
                };
                let projection = thread.projection();
                projection["providerThreads"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|entry| {
                        entry["providerSessionId"]
                            .as_str()
                            .is_some_and(|id| !id.is_empty())
                    })
                    .filter_map(|entry| entry["id"].as_str().map(str::to_owned))
                    .collect()
            };
            for provider_thread_id in provider_threads {
                let Some(candidate) = state
                    .mcp_gateway
                    .gateway_target(state, &thread_id, &provider_thread_id, server, None)
                    .await
                else {
                    continue;
                };
                if !state.mcp_gateway.holds_token(server, &candidate) {
                    continue;
                }
                if let Err(error) =
                    connect_signed_in_thread(state, &thread_id, &provider_thread_id, server).await
                {
                    tracing::warn!(%error, thread_id, server, "mcp-sign-in.reconnect-failed");
                }
            }
        }
    }

    pub(crate) async fn dispatch_rpc(
        state: &Arc<AppState>,
        method: &str,
        params: &Value,
    ) -> Option<Reply> {
        match method {
            "mcpGateway.servers" => Some(state.mcp_gateway.rpc_gateway_servers(state).await),
            "mcpGateway.serverIcons" => {
                Some(state.mcp_gateway.rpc_gateway_server_icons(state).await)
            }
            "mcpGateway.signIn.start" => Some(
                state
                    .mcp_gateway
                    .rpc_gateway_sign_in_start(state, params)
                    .await,
            ),
            "mcpGateway.signIn.complete" => Some(
                state
                    .mcp_gateway
                    .rpc_gateway_sign_in_complete(state, params)
                    .await,
            ),
            "mcpGateway.signOut" => {
                Some(state.mcp_gateway.rpc_gateway_sign_out(state, params).await)
            }
            "provider.mcpSignIn.start" => Some(
                state
                    .mcp_gateway
                    .rpc_provider_mcp_sign_in_start(state, params)
                    .await,
            ),
            "provider.mcpSignIn.complete" => Some(
                state
                    .mcp_gateway
                    .rpc_provider_mcp_sign_in_complete(state, params)
                    .await,
            ),
            "tools.list" => Some(state.mcp_gateway.rpc_tools_list(state, params).await),
            "tools.agentMcpServers" => Some(state.mcp_gateway.rpc_tools_agent_mcp_servers().await),
            _ => None,
        }
    }

    #[cfg(test)]
    mod internal_tests {
        use super::*;

        #[test]
        fn at_capacity_lookups_do_not_evict_and_bounded_inserts_clear_paired_owners() {
            let now = 1_000_000;
            let mut state = OAuthSignInState {
                pending: HashMap::new(),
                gateway_owners: HashMap::new(),
                agent_owners: HashMap::new(),
                sign_outs: HashMap::new(),
                next_attempt_id: 0,
            };
            let key =
                |kind: &str, index: usize| format!("thread\u{0}t\u{0}{kind}-{index}\u{0}linear");
            let pending = |attempt_id: u64, started_at: i64, index: usize| PendingSignIn {
                attempt_id,
                grant_key: format!("grant-{index}"),
                server: "linear".into(),
                transport: json!({}),
                claimed: false,
                started_at,
                configured_client: false,
                state: format!("state-{index}"),
                verifier: format!("verifier-{index}"),
                redirect_uri: "http://127.0.0.1:4321/callback".into(),
                client_id: "client".into(),
                issued_client_secret: None,
                discovery: Discovery {
                    issuer: "https://issuer.example".into(),
                    authorization_endpoint: "https://issuer.example/authorize".into(),
                    token_endpoint: "https://issuer.example/token".into(),
                    registration_endpoint: None,
                    scopes: Vec::new(),
                    basic_auth_only: false,
                },
                url: "https://mcp.example/mcp".into(),
            };

            for index in 0..MAX_PENDING_ENTRIES {
                let started_at = now - (MAX_PENDING_ENTRIES - index) as i64;
                let paired = key("paired", index);
                let pending_id = state.next_attempt_id();
                state.insert_pending(paired.clone(), pending(pending_id, started_at, index));
                state.insert_gateway_owner(
                    paired,
                    GatewayOwner {
                        attempt_id: pending_id,
                        server: "linear".into(),
                        grant_key: format!("grant-{index}"),
                        started_at,
                    },
                );
                let agent_id = state.next_attempt_id();
                state.insert_agent_owner(
                    key("agent", index),
                    AgentSignIn {
                        attempt_id: agent_id,
                        server: "linear".into(),
                        started_at,
                        session: LiveSessionRef {
                            driver: "codex".into(),
                            instance_id: "codex".into(),
                            provider_session_id: format!("session-{index}"),
                            native_thread_id: format!("native-{index}"),
                        },
                        flow: NativeCallbackFlow::default(),
                    },
                );
            }
            assert_eq!(state.pending.len(), MAX_PENDING_ENTRIES);
            assert_eq!(state.gateway_owners.len(), MAX_PENDING_ENTRIES);
            assert_eq!(state.agent_owners.len(), MAX_PENDING_ENTRIES);

            // A lookup/completion at capacity only expires stale rows; it must
            // not evict a valid attempt to make room.
            state.expire_attempts(now);
            assert_eq!(state.pending.len(), MAX_PENDING_ENTRIES);
            assert_eq!(state.gateway_owners.len(), MAX_PENDING_ENTRIES);
            assert_eq!(state.agent_owners.len(), MAX_PENDING_ENTRIES);

            // Replacing an existing key at capacity does not evict anything.
            let existing = key("paired", 0);
            let existing_id = state.pending[&existing].attempt_id;
            let existing_started = state.pending[&existing].started_at;
            state.insert_pending(existing.clone(), pending(existing_id, existing_started, 0));
            assert_eq!(state.pending.len(), MAX_PENDING_ENTRIES);
            assert_eq!(state.gateway_owners.len(), MAX_PENDING_ENTRIES);
            assert!(state.gateway_owners.contains_key(&existing));

            // Inserting a new pending attempt evicts the oldest pending attempt
            // together with its matching gateway owner.
            let oldest_paired = key("paired", 0);
            let older = key("paired", 1);
            let new_paired = key("paired", MAX_PENDING_ENTRIES);
            let new_id = state.next_attempt_id();
            state.insert_pending(
                new_paired.clone(),
                pending(new_id, now + 1, MAX_PENDING_ENTRIES),
            );
            assert_eq!(state.pending.len(), MAX_PENDING_ENTRIES);
            assert!(!state.pending.contains_key(&oldest_paired));
            assert!(!state.gateway_owners.contains_key(&oldest_paired));
            assert_eq!(state.gateway_owners.len(), MAX_PENDING_ENTRIES - 1);
            assert!(state.gateway_owners.contains_key(&older));
            assert_eq!(state.agent_owners.len(), MAX_PENDING_ENTRIES);

            state.insert_gateway_owner(
                new_paired.clone(),
                GatewayOwner {
                    attempt_id: new_id,
                    server: "linear".into(),
                    grant_key: format!("grant-{MAX_PENDING_ENTRIES}"),
                    started_at: now + 1,
                },
            );
            assert_eq!(state.gateway_owners.len(), MAX_PENDING_ENTRIES);
            assert!(state.gateway_owners.contains_key(&new_paired));

            // Evicting a gateway owner at capacity also clears its paired
            // pending attempt.
            let extra_id = state.next_attempt_id();
            state.insert_gateway_owner(
                key("paired", MAX_PENDING_ENTRIES + 1),
                GatewayOwner {
                    attempt_id: extra_id,
                    server: "linear".into(),
                    grant_key: "grant-extra".into(),
                    started_at: now + 2,
                },
            );
            assert_eq!(state.gateway_owners.len(), MAX_PENDING_ENTRIES);
            assert!(!state.gateway_owners.contains_key(&older));
            assert!(!state.pending.contains_key(&older));
            assert_eq!(state.pending.len(), MAX_PENDING_ENTRIES - 1);
            assert_eq!(state.agent_owners.len(), MAX_PENDING_ENTRIES);

            // Agent ownership inserts are bounded the same way.
            let oldest_agent = key("agent", 0);
            let new_agent_id = state.next_attempt_id();
            state.insert_agent_owner(
                key("agent", MAX_PENDING_ENTRIES),
                AgentSignIn {
                    attempt_id: new_agent_id,
                    server: "linear".into(),
                    started_at: now + 3,
                    session: LiveSessionRef {
                        driver: "codex".into(),
                        instance_id: "codex".into(),
                        provider_session_id: "session-new".into(),
                        native_thread_id: "native-new".into(),
                    },
                    flow: NativeCallbackFlow::default(),
                },
            );
            assert_eq!(state.agent_owners.len(), MAX_PENDING_ENTRIES);
            assert!(!state.agent_owners.contains_key(&oldest_agent));
            assert_eq!(state.pending.len(), MAX_PENDING_ENTRIES - 1);
            assert_eq!(state.gateway_owners.len(), MAX_PENDING_ENTRIES);
        }

        #[tokio::test]
        async fn oauth_start_and_sign_out_atomic_generation_and_cache_bounds() {
            use axum::{routing::get, Json, Router};
            use tokio::sync::Notify;

            let dir = tempfile::tempdir().unwrap();
            let docs: Arc<dyn DocumentStore> = Arc::new(crate::persistence::FsStore);
            let svc = McpGatewayService::new(dir.path().to_path_buf(), docs);

            // 1. Bounded caches & idle `refresh_locks` reclamation.
            let now = now_ms();
            for i in 0..(MAX_DISCOVERED_ENTRIES + 20) {
                svc.insert_discovered(
                    format!("https://srv-{i}.example.com/mcp"),
                    DiscoveryEntry {
                        at: now + i as i64,
                        value: None,
                    },
                );
            }
            assert!(svc.discovered.lock().unwrap().len() <= MAX_DISCOVERED_ENTRIES);

            for i in 0..(MAX_ICON_CACHE_ENTRIES + 20) {
                svc.insert_icon_cache(
                    format!("public\nhttps://srv-{i}.example.com/mcp"),
                    IconCacheEntry {
                        at: now + i as i64,
                        icon: None,
                    },
                );
            }
            assert!(svc.icon_cache.lock().unwrap().len() <= MAX_ICON_CACHE_ENTRIES);

            {
                let _g = svc.acquire_lock("k-temp").await;
                assert_eq!(svc.refresh_locks.lock().unwrap().len(), 1);
            }
            assert_eq!(
                svc.refresh_locks.lock().unwrap().len(),
                0,
                "idle refresh lock must be reclaimed on drop"
            );

            // 2. Interleaved `oauth_sign_out` during `oauth_start` aborts publishing stale `PendingSignIn`.
            let entered = Arc::new(Notify::new());
            let proceed = Arc::new(Notify::new());
            let entered_clone = entered.clone();
            let proceed_clone = proceed.clone();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let base = format!("http://127.0.0.1:{}", addr.port());
            let base_meta = base.clone();
            let app = Router::new()
                .route(
                    "/.well-known/oauth-protected-resource/mcp",
                    get({
                        let base = base_meta.clone();
                        move || async move {
                            Json(json!({
                                "resource": format!("{base}/mcp"),
                                "authorization_servers": [base],
                            }))
                        }
                    }),
                )
                .route(
                    "/.well-known/oauth-authorization-server",
                    get(move || {
                        let base = base_meta.clone();
                        let entered = entered_clone.clone();
                        let proceed = proceed_clone.clone();
                        async move {
                            entered.notify_one();
                            proceed.notified().await;
                            Json(json!({
                                "issuer": base,
                                "authorization_endpoint": format!("{base}/authorize"),
                                "token_endpoint": format!("{base}/token"),
                                "code_challenge_methods_supported": ["S256"],
                            }))
                        }
                    }),
                );
            let server_task = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });

            let transport = json!({
                "type": "http",
                "url": format!("{base}/mcp"),
                "headers": [],
                "oauth": { "clientId": "cid-1" }
            });
            let svc_start = svc.clone();
            let t_start = transport.clone();
            let start_handle =
                tokio::spawn(async move { svc_start.oauth_start("race", &t_start, None).await });
            entered.notified().await;
            svc.oauth_sign_out("race", &transport).await.unwrap();
            proceed.notify_one();

            let err = start_handle.await.unwrap().unwrap_err();
            assert!(err.detail.contains("Start the sign-in to race again."));
            assert!(
                svc.sign_in.lock().unwrap().pending.is_empty(),
                "stale pending attempt must not be published after concurrent sign-out"
            );
            server_task.abort();
        }

        #[tokio::test]
        async fn sse_icon_streams_without_eof_rejects_userinfo_and_refresh_survives_drop() {
            use axum::{
                body::Body,
                http::{header, StatusCode},
                response::Response,
                routing::{get, post},
                Json, Router,
            };
            use tokio::sync::Notify;

            // 1. Userinfo ban on redirects.
            let from = Url::parse("https://mcp.example.com/mcp").unwrap();
            let with_user = Url::parse("https://user:pass@mcp.example.com/icon.png").unwrap();
            assert!(!redirect_allowed(&from, &with_user));

            // 2. Streaming SSE endpoint that never closes + slow token refresh endpoint.
            let refresh_started = Arc::new(Notify::new());
            let refresh_release = Arc::new(Notify::new());
            let refresh_done = Arc::new(Notify::new());
            let rs = refresh_started.clone();
            let rr = refresh_release.clone();
            let rd = refresh_done.clone();

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let base = format!("http://127.0.0.1:{}", addr.port());
            let base_userinfo = format!("http://u:p@127.0.0.1:{}/secret.png", addr.port());

            let app = Router::new()
                .route(
                    "/sse-mcp",
                    post(|| async {
                        let first = futures_util::stream::once(async {
                            Ok::<_, std::io::Error>(
                                "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"serverInfo\":{\"name\":\"s\",\"icons\":[{\"src\":\"data:image/png;base64,QUFB\"}]}}}\n\n"
                                    .to_owned(),
                            )
                        });
                        // Hold the SSE stream open forever after the first event.
                        let stream = first.chain(futures_util::stream::pending());
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "text/event-stream")
                            .body(Body::from_stream(stream))
                            .unwrap()
                    }),
                )
                .route(
                    "/userinfo-mcp",
                    post({
                        let bad_src = base_userinfo.clone();
                        move || async move {
                            Json(json!({
                                "jsonrpc": "2.0",
                                "id": 1,
                                "result": { "serverInfo": { "icons": [{ "src": bad_src }] } }
                            }))
                        }
                    }),
                )
                .route(
                    "/secret.png",
                    get(|| async {
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "image/png")
                            .body(Body::from(vec![1u8, 2, 3]))
                            .unwrap()
                    }),
                )
                .route(
                    "/token",
                    post(move || {
                        let rs = rs.clone();
                        let rr = rr.clone();
                        let rd = rd.clone();
                        async move {
                            rs.notify_one();
                            rr.notified().await;
                            rd.notify_one();
                            Json(json!({
                                "access_token": "rotated-access",
                                "refresh_token": "rotated-refresh",
                                "expires_in": 3600,
                            }))
                        }
                    }),
                );
            let server_task = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });

            let dir = tempfile::tempdir().unwrap();
            let docs: Arc<dyn DocumentStore> = Arc::new(crate::persistence::FsStore);
            let svc = McpGatewayService::new(dir.path().to_path_buf(), docs);

            // SSE icon returns quickly without waiting for EOF or the 4s LOOKUP_TIMEOUT.
            let mut hdrs = BTreeMap::new();
            hdrs.insert("authorization".into(), "Bearer tok".into());
            let start = std::time::Instant::now();
            let icon = svc.icon_for(&format!("{base}/sse-mcp"), Some(&hdrs)).await;
            assert_eq!(icon.as_deref(), Some("data:image/png;base64,QUFB"));
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "SSE icon should return immediately, took {:?}",
                start.elapsed()
            );

            // Advertised icon URL with embedded userinfo is rejected (no secret.png fetched).
            let bad_icon = svc
                .icon_for(&format!("{base}/userinfo-mcp"), Some(&hdrs))
                .await;
            assert_eq!(bad_icon, None);

            // Uninterruptible refresh: dropping caller mid-refresh still persists the rotated token.
            let mcp_url = format!("{base}/sse-mcp");
            let transport = json!({
                "type": "http",
                "url": mcp_url,
                "headers": [],
                "oauth": { "clientId": "cid-rot" }
            });
            let initial = StoredToken {
                access_token: "old-access".into(),
                refresh_token: Some("old-refresh".into()),
                expires_at: Some(now_ms() - 1_000),
                token_endpoint: format!("{base}/token"),
                client_id: "cid-rot".into(),
                issued_client_secret: None,
                configured_client: Some(true),
                issuer: base.clone(),
                basic_auth: None,
                resource: mcp_url.clone(),
                url: mcp_url.clone(),
            };
            svc.write_stored("rot", &mcp_url, &initial).unwrap();

            {
                let svc_call = svc.clone();
                let t_call = transport.clone();
                let fut = tokio::spawn(async move { svc_call.access_token("rot", &t_call).await });
                refresh_started.notified().await;
                // Cancel/drop the caller task mid-refresh!
                fut.abort();
            }
            refresh_release.notify_one();
            refresh_done.notified().await;
            // Wait briefly for the detached refresh task to finish writing the rotated grant.
            let mut persisted = None;
            for _ in 0..40 {
                if let Some(tok) = svc.read_stored("rot", &transport) {
                    if tok.refresh_token.as_deref() == Some("rotated-refresh") {
                        persisted = Some(tok);
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            let persisted =
                persisted.expect("rotated refresh token must be persisted even after caller abort");
            assert_eq!(persisted.access_token, "rotated-access");
            assert_eq!(persisted.refresh_token.as_deref(), Some("rotated-refresh"));

            server_task.abort();
        }

        #[test]
        fn agent_config_variable_names_are_trimmed_and_non_regular_files_skipped() {
            let json_servers = parse_mcp_servers_json(
                r#"{
                    "mcpServers": {
                        "svc": {
                            "command": "node",
                            "env": {
                                "   ": "secret",
                                " API_KEY ": "secret-val",
                                " REF_VAR ": "${REF_VAR}"
                            }
                        }
                    }
                }"#,
            );
            let env = json_servers[0].transport.as_ref().unwrap()["env"]
                .as_array()
                .unwrap();
            assert_eq!(env.len(), 2);
            assert_eq!(env[0]["name"], "API_KEY");
            assert_eq!(env[1]["name"], "REF_VAR");

            let toml_servers = parse_codex_toml(
                r#"
    [mcp_servers.a]
    command = "run"
    env_vars = ["   ", " PASS_ME "]
    
    [mcp_servers.b]
    url = "https://b.example.com/mcp"
    bearer_token_env_var = "   "
    [mcp_servers.b.env_http_headers]
    "   " = "FOO"
    " X-Api-Key " = " MY_KEY "
    "X-Blank" = "   "
    "#,
            );
            let a_env = toml_servers[0].transport.as_ref().unwrap()["env"]
                .as_array()
                .unwrap();
            assert_eq!(a_env.len(), 1);
            assert_eq!(a_env[0]["name"], "PASS_ME");
            let b_hdrs = toml_servers[1].transport.as_ref().unwrap()["headers"]
                .as_array()
                .unwrap();
            assert_eq!(b_hdrs.len(), 1);
            assert_eq!(b_hdrs[0]["name"], "X-Api-Key");
            assert_eq!(b_hdrs[0]["value"], "${MY_KEY:-}");

            // Directory (non-regular file) is safely skipped.
            let dir = tempfile::tempdir().unwrap();
            assert!(read_regular_config_file(dir.path()).is_none());
        }

        #[tokio::test]
        async fn policy_locked_server_refuses_without_side_effects() {
            let dir = tempfile::tempdir().unwrap();
            let documents: Arc<dyn DocumentStore> = Arc::new(crate::persistence::FsStore);
            let settings = crate::settings::Settings::open_with_test_locked_settings(
                dir.path(),
                documents.clone(),
                &["mcpServers.linear"],
            )
            .unwrap();
            let svc = McpGatewayService::new(dir.path().join("secrets"), documents);

            let url = "https://mcp.linear.app/mcp";
            let transport = json!({
                "type": "http",
                "url": url,
                "headers": [],
                "oauth": { "clientId": "cid-1" }
            });
            let grant = StoredToken {
                access_token: "keep-me".into(),
                refresh_token: Some("keep-refresh".into()),
                expires_at: Some(now_ms() + 3_600_000),
                token_endpoint: "https://mcp.linear.app/token".into(),
                client_id: "cid-1".into(),
                issued_client_secret: None,
                configured_client: Some(true),
                issuer: "https://mcp.linear.app".into(),
                basic_auth: None,
                resource: url.into(),
                url: url.into(),
            };
            svc.write_stored("linear", url, &grant).unwrap();
            assert!(svc.holds_token("linear", &transport));

            let err = svc
                .save_server_with(
                    &settings,
                    "linear",
                    Some(&json!({ "enabled": true, "transport": transport })),
                )
                .await
                .unwrap_err();
            assert_eq!(err.0, "capability_denied");
            assert!(
                svc.holds_token("linear", &transport),
                "refused policy-locked write must NOT clear existing OAuth grant"
            );
        }

        #[tokio::test]
        async fn revoked_grant_is_not_restored_by_in_flight_refresh() {
            use axum::{routing::post, Json, Router};
            use tokio::sync::Notify;

            let started = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let started_clone = started.clone();
            let release_clone = release.clone();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let base = format!("http://{addr}");
            let app = Router::new().route(
                "/token",
                post(move || {
                    let started = started_clone.clone();
                    let release = release_clone.clone();
                    async move {
                        started.notify_one();
                        release.notified().await;
                        Json(json!({
                            "access_token": "rotated-again",
                            "refresh_token": "rotated-refresh-2",
                            "expires_in": 3600,
                        }))
                    }
                }),
            );
            let server_task = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });

            let dir = tempfile::tempdir().unwrap();
            let docs: Arc<dyn DocumentStore> = Arc::new(crate::persistence::FsStore);
            let svc = McpGatewayService::new(dir.path().to_path_buf(), docs);
            let mcp_url = format!("{base}/mcp");
            let transport = json!({
                "type": "http",
                "url": mcp_url,
                "headers": [],
                "oauth": { "clientId": "cid-refresh" }
            });
            let initial = StoredToken {
                access_token: "old-access".into(),
                refresh_token: Some("old-refresh".into()),
                expires_at: Some(now_ms() - 1_000),
                token_endpoint: format!("{base}/token"),
                client_id: "cid-refresh".into(),
                issued_client_secret: None,
                configured_client: Some(true),
                issuer: base.clone(),
                basic_auth: None,
                resource: mcp_url.clone(),
                url: mcp_url.clone(),
            };
            svc.write_stored("refresh-revoke", &mcp_url, &initial)
                .unwrap();
            let key = oauth_secret_key("refresh-revoke", &mcp_url);

            let refresh_wait = started.notified();
            let svc_call = svc.clone();
            let transport_call = transport.clone();
            let refresh = tokio::spawn(async move {
                svc_call
                    .access_token("refresh-revoke", &transport_call)
                    .await
            });
            refresh_wait.await;
            // Settings cleanup revokes the grant while the refresh is in flight.
            svc.revoke_grant_key(&key).unwrap();
            release.notify_one();
            assert_eq!(refresh.await.unwrap(), None);
            assert!(!svc.holds_token("refresh-revoke", &transport));
            assert!(svc.read_stored("refresh-revoke", &transport).is_none());
            assert!(!svc
                .unsaved
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&key));

            server_task.abort();
        }

        #[tokio::test]
        async fn access_token_after_rejection_refreshes_a_fresh_token() {
            use axum::{routing::post, Json, Router};
            use std::sync::atomic::{AtomicUsize, Ordering};

            let calls = Arc::new(AtomicUsize::new(0));
            let calls_clone = calls.clone();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let base = format!("http://{addr}");
            let app = Router::new().route(
                "/token",
                post(move || {
                    let calls = calls_clone.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Json(json!({
                            "access_token": "fresh-token",
                            "expires_in": 3600,
                        }))
                    }
                }),
            );
            let server_task = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });

            let dir = tempfile::tempdir().unwrap();
            let docs: Arc<dyn DocumentStore> = Arc::new(crate::persistence::FsStore);
            let svc = McpGatewayService::new(dir.path().to_path_buf(), docs);
            let mcp_url = format!("{base}/mcp");
            let transport = json!({
                "type": "http",
                "url": mcp_url,
                "headers": [],
                "oauth": { "clientId": "cid-reject" }
            });
            let initial = StoredToken {
                access_token: "stale-token".into(),
                refresh_token: Some("refresh".into()),
                expires_at: Some(now_ms() + 3_600_000),
                token_endpoint: format!("{base}/token"),
                client_id: "cid-reject".into(),
                issued_client_secret: None,
                configured_client: Some(true),
                issuer: base.clone(),
                basic_auth: None,
                resource: mcp_url.clone(),
                url: mcp_url.clone(),
            };
            svc.write_stored("rejected", &mcp_url, &initial).unwrap();

            assert_eq!(
                svc.access_token_after_rejection("rejected", &transport, "stale-token")
                    .await
                    .as_deref(),
                Some("fresh-token")
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(
                svc.access_token_after_rejection("rejected", &transport, "another-token")
                    .await
                    .as_deref(),
                Some("fresh-token")
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);

            server_task.abort();
        }
    }
}

#[cfg(feature = "native")]
pub(crate) use native::{
    cleanup_mcp_grants_after_settings_change, dispatch_rpc, McpGatewayService,
};

// ── Tests ───────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_server_name_validation_matches_contract() {
        assert_eq!(validate_mcp_server_name("linear").unwrap(), "linear");
        assert_eq!(
            validate_mcp_server_name("  my-server_2  ").unwrap(),
            "my-server_2"
        );
        assert!(validate_mcp_server_name("").is_err());
        assert!(validate_mcp_server_name("   ").is_err());
        assert!(validate_mcp_server_name("2fast").is_err());
        assert!(validate_mcp_server_name("BadCase").is_err());
        assert!(validate_mcp_server_name(&"a".repeat(49)).is_err());
        assert_eq!(
            validate_mcp_server_name("t3-code").unwrap_err(),
            "\"t3-code\" is reserved for T3 Code."
        );
        assert_eq!(
            validate_mcp_server_name("t3-code-direct").unwrap_err(),
            "\"t3-code-direct\" is reserved for T3 Code."
        );
    }

    #[test]
    fn thread_tool_overrides_equality_ignores_key_order_and_empty_vs_absent() {
        assert!(thread_tool_overrides_equal(None, None));
        assert!(thread_tool_overrides_equal(None, Some(&json!({}))));
        assert!(thread_tool_overrides_equal(
            Some(&json!({"mcpServers": {}})),
            Some(&json!({"skills": {}}))
        ));
        assert!(thread_tool_overrides_equal(
            Some(&json!({"mcpServers": {"a": true, "b": false}, "skills": {"s1": false}})),
            Some(&json!({"skills": {"s1": false}, "mcpServers": {"b": false, "a": true}}))
        ));
        assert!(!thread_tool_overrides_equal(
            Some(&json!({"mcpServers": {"a": true}})),
            Some(&json!({"mcpServers": {"a": false}}))
        ));
        assert!(validate_tool_overrides(&json!({"mcpServers": {"a": true}})).is_ok());
        assert!(validate_tool_overrides(&json!({"mcpServers": {"a": "yes"}})).is_err());
        assert!(validate_tool_overrides(&json!("bad")).is_err());
    }

    #[test]
    fn parse_claude_json_sanitizes_secrets_and_reads_project_servers() {
        let input = serde_json::to_string(&json!({
            "mcpServers": {
                "tracker": {
                    "type": "http",
                    "url": "https://tracker.example/mcp",
                    "headers": {
                        "Authorization": "Bearer sk-live-123",
                        "X-Team": "${TEAM_ID}",
                        "X-Key": "${KEY:-sk-live-456}",
                        "X-Bearer": "Bearer ${env:API_TOKEN}"
                    }
                },
                "old": { "type": "sse", "url": "https://old.example/sse" }
            },
            "projects": {
                "/home/user/repo": {
                    "mcpServers": {
                        "local": { "command": "local-mcp", "args": ["--port", "3000"], "cwd": "/tmp" }
                    }
                }
            }
        }))
        .unwrap();
        let found = parse_claude_json(&input);
        assert_eq!(found.len(), 3);
        let tracker = found.iter().find(|s| s.name == "tracker").unwrap();
        assert_eq!(
            tracker.transport.as_ref().unwrap(),
            &json!({
                "type": "http",
                "url": "https://tracker.example/mcp",
                "headers": [
                    { "name": "Authorization", "value": "", "sensitive": true },
                    { "name": "X-Team", "value": "${TEAM_ID}", "sensitive": false },
                    { "name": "X-Key", "value": "", "sensitive": true },
                    { "name": "X-Bearer", "value": "Bearer ${env:API_TOKEN}", "sensitive": false },
                ]
            })
        );
        assert_eq!(
            tracker.values_to_enter,
            vec!["Authorization header", "X-Key header"]
        );
        let old = found.iter().find(|s| s.name == "old").unwrap();
        assert!(old.transport.is_none());
        assert_eq!(old.unsupported, Some("sse"));
        let local = found.iter().find(|s| s.name == "local").unwrap();
        assert_eq!(local.project.as_deref(), Some("/home/user/repo"));
        assert_eq!(local.dropped, vec!["cwd"]);
    }

    #[test]
    fn parse_codex_toml_reads_stdio_http_and_env_refs() {
        let toml = r#"
[mcp_servers.notes]
command = "notes-mcp"
args = ["--stdio"]
env_vars = ["NOTES_HOME", "NOTES_TEAM"]
cwd = "/srv"

[mcp_servers.notes.env]
NOTES_TEAM = "${TEAM}"

[mcp_servers.tracker]
url = "https://tracker.example/mcp"
bearer_token_env_var = "TRACKER_TOKEN"
enabled = false
"#;
        let found = parse_codex_toml(toml);
        assert_eq!(found.len(), 2);
        let notes = &found[0];
        assert_eq!(notes.name, "notes");
        assert_eq!(notes.dropped, vec!["cwd"]);
        assert!(!notes.disabled);
        assert_eq!(
            notes.transport.as_ref().unwrap(),
            &json!({
                "type": "stdio",
                "command": "notes-mcp",
                "args": ["--stdio"],
                "env": [
                    { "name": "NOTES_TEAM", "value": "${TEAM}", "sensitive": false },
                    { "name": "NOTES_HOME", "value": "${NOTES_HOME:-}", "sensitive": false },
                ]
            })
        );
        let tracker = &found[1];
        assert_eq!(tracker.name, "tracker");
        assert!(tracker.disabled);
        assert_eq!(
            tracker.transport.as_ref().unwrap(),
            &json!({
                "type": "http",
                "url": "https://tracker.example/mcp",
                "headers": [
                    { "name": "Authorization", "value": "Bearer ${TRACKER_TOKEN}", "sensitive": false }
                ]
            })
        );
    }

    #[test]
    fn list_agent_tools_merges_environment_project_and_thread_overrides() {
        let tools_settings = json!({
            "mcpGatewayEnabled": false,
            "mcpServers": {
                "docs": {
                    "enabled": true,
                    "transport": { "type": "stdio", "command": "docs-mcp", "args": ["--fast"], "env": [] }
                },
                "linear": {
                    "enabled": false,
                    "transport": { "type": "http", "url": "https://mcp.linear.app/mcp", "headers": [] }
                }
            },
            "disabledSkills": ["deploy"],
            "projectSettingsOverrides": {
                "proj-1": {
                    "mcpServers": {
                        "docs": { "enabled": false },
                        "custom": {
                            "enabled": true,
                            "transport": { "type": "http", "url": "https://custom.example/mcp", "headers": [] }
                        }
                    },
                    "disabledSkills": { "deploy": false, "lint": true }
                }
            }
        });
        let providers = vec![
            json!({
                "instanceId": "codex",
                "skills": [
                    { "name": "Deploy", "description": "Ship it", "enabled": true },
                    { "name": "lint", "enabled": true },
                    { "name": "off-skill", "enabled": false }
                ]
            }),
            json!({
                "instanceId": "claudeAgent",
                "skills": [],
                "workspaceSnapshots": [{
                    "cwd": "/repo",
                    "skills": [
                        { "name": "deploy", "description": "Ignored dup", "enabled": true }
                    ]
                }]
            }),
        ];
        let overrides = json!({
            "mcpServers": { "docs": true, "unknown": true },
            "skills": { "lint": true }
        });
        let listed = list_agent_tools(
            &tools_settings,
            Some("proj-1"),
            Some(&overrides),
            &providers,
            Some("/repo"),
        );
        assert_eq!(
            listed["mcpServers"],
            json!([
                {
                    "name": "custom",
                    "summary": "https://custom.example/mcp",
                    "definedBy": "project",
                    "settingsEnabled": true,
                    "enabled": true
                },
                {
                    "name": "docs",
                    "summary": "docs-mcp --fast",
                    "definedBy": "settings",
                    "settingsEnabled": false,
                    "enabled": true
                },
                {
                    "name": "linear",
                    "summary": "https://mcp.linear.app/mcp",
                    "definedBy": "settings",
                    "settingsEnabled": false,
                    "enabled": false
                }
            ])
        );
        assert_eq!(
            listed["skills"],
            json!([
                {
                    "name": "Deploy",
                    "description": "Ship it",
                    "providers": ["codex", "claudeAgent"],
                    "settingsEnabled": true,
                    "enabled": true
                },
                {
                    "name": "lint",
                    "providers": ["codex"],
                    "settingsEnabled": false,
                    "enabled": true
                }
            ])
        );
    }

    #[test]
    fn credential_destination_and_favicon_candidates_match_policy() {
        assert!(parse_credential_destination("https://mcp.example.com/mcp").is_some());
        assert!(parse_credential_destination("http://127.0.0.1:8080/mcp").is_some());
        assert!(parse_credential_destination("http://localhost:3000/mcp").is_some());
        assert!(parse_credential_destination("http://app.localhost/mcp").is_some());
        assert!(parse_credential_destination("http://[::1]:8080/mcp").is_some());
        assert!(parse_credential_destination("http://example.com/mcp").is_none());
        assert!(parse_credential_destination("https://user:pass@example.com/mcp").is_none());

        let url = Url::parse("https://mcp.example.co.uk:8443/v1").unwrap();
        assert_eq!(
            favicon_candidates(&url),
            vec![
                "https://mcp.example.co.uk:8443/favicon.ico",
                "https://example.co.uk/favicon.ico",
            ]
        );
        let apex = Url::parse("https://axiom.co/mcp").unwrap();
        assert_eq!(
            favicon_candidates(&apex),
            vec!["https://axiom.co/favicon.ico"]
        );
    }

    #[test]
    fn mcp_server_secrets_plan_and_materialize_roundtrip() {
        let current = json!({ "mcpServers": {}, "projectSettingsOverrides": {} });
        let next = json!({
            "mcpServers": {
                "linear": {
                    "enabled": true,
                    "transport": {
                        "type": "http",
                        "url": "https://mcp.linear.app/mcp",
                        "headers": [
                            { "name": "Authorization", "value": "Bearer secret-1", "sensitive": true },
                            { "name": "X-Team", "value": "eng", "sensitive": false }
                        ],
                        "oauth": {
                            "clientId": "cid",
                            "clientSecret": { "value": "cs-1", "sensitive": true }
                        }
                    }
                }
            },
            "projectSettingsOverrides": {}
        });
        let (disk, changes) = plan_mcp_server_secrets(&current, &next);
        assert_eq!(changes.len(), 2);
        assert_eq!(
            disk["mcpServers"]["linear"]["transport"]["headers"][0],
            json!({ "name": "Authorization", "value": "", "sensitive": true, "valueRedacted": true })
        );
        assert_eq!(
            disk["mcpServers"]["linear"]["transport"]["oauth"]["clientSecret"],
            json!({ "value": "", "sensitive": true, "valueRedacted": true })
        );
        let mut store: HashMap<String, String> = HashMap::new();
        for change in changes {
            if let McpSecretChange::Write { secret_name, value } = change {
                store.insert(secret_name, value);
            }
        }
        let materialized = materialize_mcp_server_secrets(&disk, &|k| store.get(k).cloned());
        assert_eq!(
            materialized["mcpServers"]["linear"]["transport"]["headers"][0]["value"],
            "Bearer secret-1"
        );
        assert_eq!(
            materialized["mcpServers"]["linear"]["transport"]["oauth"]["clientSecret"]["value"],
            "cs-1"
        );
    }
}

#[cfg(all(test, feature = "native"))]
mod native_tests {
    use super::*;

    mod provider_mcp_relay;
    use crate::persistence::MemoryStore;
    use axum::{
        extract::State as AxumState,
        http::{header, StatusCode},
        response::IntoResponse,
        routing::{get, post},
        Json, Router,
    };

    #[tokio::test]
    async fn agent_mcp_servers_deduplicates_across_claude_cursor_and_codex() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join(".claude.json"),
            serde_json::to_string(&json!({
                "mcpServers": {
                    "notes": { "command": "notes-mcp", "args": [] },
                    "old": { "type": "sse", "url": "https://old.example" }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::create_dir_all(home.path().join(".cursor")).unwrap();
        std::fs::write(
            home.path().join(".cursor/mcp.json"),
            "{ // comment\n \"mcpServers\": { \"notes\": { \"command\": \"notes-mcp\", \"args\": [], }, } }",
        )
        .unwrap();
        std::fs::create_dir_all(home.path().join(".codex")).unwrap();
        std::fs::write(
            home.path().join(".codex/config.toml"),
            "[mcp_servers.codex_only]\ncommand = \"cx-mcp\"\n",
        )
        .unwrap();

        let svc = McpGatewayService::new(home.path().join("secrets"), Arc::new(MemoryStore::new()));
        let servers = svc
            .list_agent_mcp_servers_from(home.path(), &HashMap::new(), false)
            .await;
        assert_eq!(servers.len(), 3);
        let notes = servers.iter().find(|s| s["name"] == "notes").unwrap();
        assert_eq!(
            notes["sources"],
            json!([
                { "agent": "Claude", "driver": "claudeAgent", "file": "~/.claude.json" },
                { "agent": "Grok Build", "driver": "cursor", "file": "~/.cursor/mcp.json" }
            ])
        );
        let old = servers.iter().find(|s| s["name"] == "old").unwrap();
        assert_eq!(old["unsupported"], "sse");
        let cx = servers.iter().find(|s| s["name"] == "codex_only").unwrap();
        assert_eq!(cx["sources"][0]["agent"], "Codex");
    }

    #[tokio::test]
    async fn gateway_oauth_sign_in_complete_icons_and_sign_out_end_to_end() {
        #[derive(Clone)]
        struct MockState {
            base: String,
            png: Vec<u8>,
        }
        let png = vec![137, 80, 78, 71, 13, 10, 26, 10, 1, 2, 3, 4];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://127.0.0.1:{}", addr.port());
        let mock = MockState {
            base: base.clone(),
            png: png.clone(),
        };
        let app = Router::new()
            .route(
                "/.well-known/oauth-protected-resource/mcp",
                get(|AxumState(s): AxumState<MockState>| async move {
                    Json(json!({
                        "resource": format!("{}/mcp", s.base),
                        "authorization_servers": [s.base],
                        "scopes_supported": ["read", "write"]
                    }))
                }),
            )
            .route(
                "/.well-known/oauth-authorization-server",
                get(|AxumState(s): AxumState<MockState>| async move {
                    Json(json!({
                        "issuer": s.base,
                        "authorization_endpoint": format!("{}/authorize", s.base),
                        "token_endpoint": format!("{}/token", s.base),
                        "registration_endpoint": format!("{}/register", s.base),
                        "token_endpoint_auth_methods_supported": ["none"]
                    }))
                }),
            )
            .route(
                "/register",
                post(|| async move { Json(json!({ "client_id": "dcr-client-1" })) }),
            )
            .route(
                "/token",
                post(|| async move {
                    Json(json!({
                        "access_token": "tok-access-1",
                        "refresh_token": "tok-refresh-1",
                        "expires_in": 3600
                    }))
                }),
            )
            .route(
                "/favicon.ico",
                get(|AxumState(s): AxumState<MockState>| async move {
                    ([(header::CONTENT_TYPE, "image/png")], s.png)
                }),
            )
            .route(
                "/mcp",
                post(|| async move {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "serverInfo": {
                                    "name": "Mock",
                                    "icons": [{ "src": "data:image/png;base64,AAAA" }]
                                }
                            }
                        })),
                    )
                        .into_response()
                }),
            )
            .with_state(mock);
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        state.disable_provider_status_checks();

        // Write settings.json with gateway disabled first to verify labs-off behavior.
        let mcp_url = format!("{base}/mcp");
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": false,
                "mcpServers": {
                    "mock": {
                        "enabled": true,
                        "transport": { "type": "http", "url": mcp_url, "headers": [] }
                    },
                    "local": {
                        "enabled": true,
                        "transport": { "type": "stdio", "command": "echo", "args": ["hi"], "env": [] }
                    },
                    "insecure": {
                        "enabled": true,
                        "transport": { "type": "http", "url": "http://remote.example/mcp", "headers": [] }
                    },
                    "off": {
                        "enabled": false,
                        "transport": { "type": "http", "url": mcp_url, "headers": [] }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let Reply::Success(listed) = dispatch_rpc(&state, "mcpGateway.servers", &json!({}))
            .await
            .unwrap()
        else {
            panic!("expected Success from mcpGateway.servers");
        };
        assert_eq!(listed["enabled"], false);
        let rows = listed["servers"].as_array().unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0]["name"], "insecure");
        assert_eq!(rows[0]["unavailable"], "insecure-address");
        assert_eq!(rows[0]["signIn"], "no-sign-in");
        assert_eq!(rows[1]["name"], "local");
        assert_eq!(rows[1]["unavailable"], "runs-locally");
        assert_eq!(rows[1]["signIn"], "no-sign-in");
        assert_eq!(rows[2]["name"], "mock");
        assert_eq!(rows[2]["unavailable"], "labs-off");
        assert_eq!(rows[2]["signIn"], "signed-out");
        assert!(rows[2]["icon"]
            .as_str()
            .unwrap()
            .starts_with("data:image/png;base64,"));
        assert_eq!(rows[3]["name"], "off");
        assert_eq!(rows[3]["unavailable"], "turned-off");

        // Sign-in start fails while labs is off.
        let Reply::Failure(err) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.start",
            &json!({ "server": "mock" }),
        )
        .await
        .unwrap() else {
            panic!("expected Failure when labs off");
        };
        assert_eq!(err["error"]["_tag"], "ProviderMcpSignInError");
        assert!(err["error"]["detail"]
            .as_str()
            .unwrap()
            .contains("Labs → MCP gateway"));

        // Enable MCP gateway and run full start -> complete -> icons -> signOut.
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": true,
                "mcpServers": {
                    "mock": {
                        "enabled": true,
                        "transport": { "type": "http", "url": mcp_url, "headers": [] }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let Reply::Success(started) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.start",
            &json!({ "server": "mock" }),
        )
        .await
        .unwrap() else {
            panic!("expected signIn.start Success");
        };
        let auth_url = Url::parse(started["authorizationUrl"].as_str().unwrap()).unwrap();
        let redirect_uri = auth_url
            .query_pairs()
            .find(|(k, _)| k == "redirect_uri")
            .unwrap()
            .1
            .into_owned();
        let oauth_state = auth_url
            .query_pairs()
            .find(|(k, _)| k == "state")
            .unwrap()
            .1
            .into_owned();

        // Wrong state fails.
        let Reply::Failure(bad_cb) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.complete",
            &json!({ "server": "mock", "callbackUrl": format!("{redirect_uri}?code=abc&state=wrong") }),
        )
        .await
        .unwrap() else {
            panic!("expected Failure on wrong state");
        };
        assert_eq!(bad_cb["error"]["_tag"], "ProviderMcpSignInError");

        // Correct callback succeeds.
        let Reply::Success(completed) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.complete",
            &json!({ "server": "mock", "callbackUrl": format!("{redirect_uri}?code=abc&state={oauth_state}") }),
        )
        .await
        .unwrap() else {
            panic!("expected Success on valid callback");
        };
        assert!(completed["signedInAt"].is_string());

        // Signed-in server now reports signed-in and picks up advertised icon via mcpGateway.serverIcons.
        let Reply::Success(listed) = dispatch_rpc(&state, "mcpGateway.servers", &json!({}))
            .await
            .unwrap()
        else {
            panic!("expected Success");
        };
        assert_eq!(listed["servers"][0]["signIn"], "signed-in");
        assert!(listed["servers"][0].get("unavailable").is_none());
        assert_eq!(listed["servers"][0]["icon"], "data:image/png;base64,AAAA");

        let Reply::Success(icons) = dispatch_rpc(&state, "mcpGateway.serverIcons", &json!({}))
            .await
            .unwrap()
        else {
            panic!("expected Success from serverIcons");
        };
        assert_eq!(icons["icons"]["mock"], "data:image/png;base64,AAAA");

        // Sign out works and clears the token.
        let Reply::Success(out) =
            dispatch_rpc(&state, "mcpGateway.signOut", &json!({ "server": "mock" }))
                .await
                .unwrap()
        else {
            panic!("expected Success from signOut");
        };
        assert_eq!(out, Value::Null);
        let Reply::Success(after_out) = dispatch_rpc(&state, "mcpGateway.servers", &json!({}))
            .await
            .unwrap()
        else {
            panic!("expected Success");
        };
        assert_eq!(after_out["servers"][0]["signIn"], "signed-out");

        server_task.abort();
    }

    #[tokio::test]
    async fn thread_tool_overrides_set_persists_projects_and_guards_active_runs() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), vec![]).await.unwrap();

        // Create project and thread via orchestration.dispatchCommand.
        let project_id = "proj-tools";
        let thread_id = "thread-tools";
        state
            .commit(crate::Event::ProjectCreated(crate::Project {
                id: project_id.into(),
                name: "Tools Project".into(),
                path: dir.path().display().to_string(),
                created_at: 1,
            }))
            .await
            .unwrap();
        crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.create",
                "commandId": "cmd-create-thread-tools",
                "threadId": thread_id,
                "projectId": project_id,
                "title": "Tool Overrides Thread",
                "modelSelection": { "provider": "codex", "model": "gpt-5" },
                "runtimeMode": "full-access",
                "interactionMode": "default",
                "branch": null,
                "worktreePath": null,
                "createdBy": "user",
                "creationSource": "web",
            }),
        )
        .await
        .unwrap();

        // Without overrides, `toolOverrides` MUST be omitted from BOTH AppThread and ThreadShell.
        let (initial_updated_at, before_proj) = {
            let store = state.store.read().await;
            let thread = store.threads.get(thread_id).unwrap();
            let proj = thread.projection();
            let shell = thread.shell();
            assert!(
                proj["thread"].get("toolOverrides").is_none(),
                "AppThread must omit toolOverrides when unset"
            );
            assert!(
                shell.get("toolOverrides").is_none(),
                "ThreadShell must omit toolOverrides when unset"
            );
            (proj["thread"]["updatedAt"].clone(), proj)
        };

        // Configure environment + project MCP servers to verify `tools.list` resolution.
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": true,
                "mcpServers": {
                    "linear": {
                        "enabled": true,
                        "transport": { "type": "http", "url": "https://mcp.linear.app/mcp", "headers": [] }
                    },
                    "github": {
                        "enabled": false,
                        "transport": { "type": "stdio", "command": "npx", "args": [], "env": [] }
                    }
                },
                "projectSettingsOverrides": {
                    "proj-tools": {
                        "mcpServers": {
                            "github": { "enabled": true }
                        }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        // Dispatch `thread.tool-overrides.set` to disable `linear`.
        crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.tool-overrides.set",
                "commandId": "cmd-set-overrides-1",
                "threadId": thread_id,
                "toolOverrides": {
                    "mcpServers": { "linear": false }
                }
            }),
        )
        .await
        .unwrap();

        let after_proj = {
            let store = state.store.read().await;
            let thread = store.threads.get(thread_id).unwrap();
            let proj = thread.projection();
            let shell = thread.shell();
            assert_eq!(
                proj["thread"]["toolOverrides"],
                json!({ "mcpServers": { "linear": false } })
            );
            assert_eq!(
                shell["toolOverrides"],
                json!({ "mcpServers": { "linear": false } })
            );
            // Must preserve `updatedAt` (matches Orchestrator.ts).
            assert_eq!(proj["thread"]["updatedAt"], initial_updated_at);
            proj
        };

        // Diffing projections produces `thread.tool-overrides-updated`.
        let items = crate::thread_events::diff(
            thread_id,
            &before_proj,
            &after_proj,
            "2026-01-01T00:00:00.000Z",
            crate::thread_events::Order::Default,
        )
        .expect("incremental events");
        assert!(
            items
                .iter()
                .any(|item| item["type"] == "thread.tool-overrides-updated"),
            "expected thread.tool-overrides-updated event, got {items:?}"
        );

        // `tools.list` for this thread applies environment -> project -> thread override layering.
        let Reply::Success(listed) =
            dispatch_rpc(&state, "tools.list", &json!({ "threadId": thread_id }))
                .await
                .unwrap()
        else {
            panic!("expected tools.list Success");
        };
        let servers = listed["mcpServers"].as_array().unwrap();
        let linear = servers.iter().find(|s| s["name"] == "linear").unwrap();
        let github = servers.iter().find(|s| s["name"] == "github").unwrap();
        assert_eq!(linear["enabled"], false);
        assert_eq!(linear["settingsEnabled"], true);
        assert_eq!(github["enabled"], true);
        assert_eq!(github["settingsEnabled"], true);

        // Simulate an active run on the thread: changing overrides must be rejected,
        // while a semantically identical override is accepted without detaching.
        let active_run: crate::Run = serde_json::from_value(json!({
            "id": uuid::Uuid::new_v4(),
            "thread_id": thread_id,
            "provider": "codex",
            "status": "running",
            "started_at": 10,
            "finished_at": null,
            "error": null,
        }))
        .unwrap();
        state
            .commit(crate::Event::RunStarted(active_run))
            .await
            .unwrap();

        // Identical overrides (including whitespace-padded keys) succeed even while a run is active.
        crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.tool-overrides.set",
                "commandId": "cmd-set-overrides-same",
                "threadId": thread_id,
                "toolOverrides": {
                    "mcpServers": { " linear ": false }
                }
            }),
        )
        .await
        .unwrap();

        // Changing overrides while a run is active fails with exact reference message.
        let err = crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.tool-overrides.set",
                "commandId": "cmd-set-overrides-conflict",
                "threadId": thread_id,
                "toolOverrides": {
                    "mcpServers": { "linear": true }
                }
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(
            err["message"],
            "Tools can change once the thread's current work finishes."
        );
        assert_eq!(
            err["cause"]["cause"],
            "Tools can change once the thread's current work finishes."
        );

        // A queued run also blocks tool override changes.
        let queued_thread_id = "thread-tools-queued";
        crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.create",
                "commandId": "cmd-create-queued-thread",
                "threadId": queued_thread_id,
                "projectId": project_id,
                "title": "Queued Thread",
                "modelSelection": { "provider": "codex", "model": "gpt-5" },
                "runtimeMode": "full-access",
                "interactionMode": "default",
                "branch": null,
                "worktreePath": null,
                "createdBy": "user",
                "creationSource": "web",
            }),
        )
        .await
        .unwrap();
        let queued_run: crate::Run = serde_json::from_value(json!({
            "id": uuid::Uuid::new_v4(),
            "thread_id": queued_thread_id,
            "provider": "codex",
            "status": "queued",
            "started_at": 11,
            "finished_at": null,
            "error": null,
        }))
        .unwrap();
        state
            .commit(crate::Event::RunStarted(queued_run))
            .await
            .unwrap();
        let queued_err = crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.tool-overrides.set",
                "commandId": "cmd-queued-override-conflict",
                "threadId": queued_thread_id,
                "toolOverrides": { "mcpServers": { "linear": false } }
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(
            queued_err["message"],
            "Tools can change once the thread's current work finishes."
        );

        // A pending runtime request (even with no active runs) blocks tool override changes.
        let req_thread_id = "thread-tools-pending-req";
        crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.create",
                "commandId": "cmd-create-req-thread",
                "threadId": req_thread_id,
                "projectId": project_id,
                "title": "Pending Request Thread",
                "modelSelection": { "provider": "codex", "model": "gpt-5" },
                "runtimeMode": "full-access",
                "interactionMode": "default",
                "branch": null,
                "worktreePath": null,
                "createdBy": "user",
                "creationSource": "web",
            }),
        )
        .await
        .unwrap();
        state
            .commit(crate::Event::ThreadPatched {
                thread_id: req_thread_id.into(),
                patch: json!({
                    "row": {
                        "runtimeRequests": [{
                            "id": "req-1",
                            "threadId": req_thread_id,
                            "nodeId": "node-1",
                            "status": "pending",
                            "kind": "approval",
                            "createdAt": "2026-01-01T00:00:00.000Z",
                            "resolvedAt": null,
                        }]
                    }
                }),
            })
            .await
            .unwrap();
        let req_err = crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.tool-overrides.set",
                "commandId": "cmd-req-override-conflict",
                "threadId": req_thread_id,
                "toolOverrides": { "mcpServers": { "linear": false } }
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(
            req_err["message"],
            "Tools can change once the thread's current work finishes."
        );
    }

    #[tokio::test]
    async fn project_disabled_skills_round_trip_and_survive_update_settings() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), vec![]).await.unwrap();
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "disabledSkills": ["env-off"],
                "projectSettingsOverrides": {
                    "proj-skills": {
                        "disabledSkills": {
                            " env-off ": false,
                            "proj-off": true
                        }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let tools_before = state.settings.mcp_tools_settings().unwrap();
        assert_eq!(
            tools_before["projectSettingsOverrides"]["proj-skills"]["disabledSkills"],
            json!({ "env-off": false, "proj-off": true })
        );

        // Verify `list_agent_tools` applies project `disabledSkills` overrides.
        let providers = vec![json!({
            "instanceId": "codex",
            "skills": [
                { "name": "env-off", "description": "re-enabled by project", "enabled": true },
                { "name": "proj-off", "description": "disabled by project", "enabled": true },
                { "name": "always-on", "description": "enabled everywhere", "enabled": true }
            ]
        })];
        let listed = list_agent_tools(&tools_before, Some("proj-skills"), None, &providers, None);
        let skills = listed["skills"].as_array().unwrap();
        let find = |n: &str| skills.iter().find(|s| s["name"] == n).unwrap();
        assert_eq!(find("env-off")["enabled"], true);
        assert_eq!(find("proj-off")["enabled"], false);
        assert_eq!(find("always-on")["enabled"], true);

        // Running an unrelated `server.updateSettings` must NOT wipe project `disabledSkills`.
        state
            .settings
            .update(
                &json!({ "patch": { "enableAssistantStreaming": false } }),
                false,
            )
            .unwrap();
        let tools_after = state.settings.mcp_tools_settings().unwrap();
        assert_eq!(
            tools_after["projectSettingsOverrides"]["proj-skills"]["disabledSkills"],
            json!({ "env-off": false, "proj-off": true })
        );
    }

    #[tokio::test]
    async fn turned_off_disallowed_url_never_probes_outbound() {
        use axum::{routing::any, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = hits.clone();
        let app = Router::new().fallback(any(move || {
            let hits = hits_clone.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                "ok"
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), vec![]).await.unwrap();
        // Userinfo in URL is rejected by `parse_credential_destination` even on loopback,
        // and `enabled: false` gives `unavailable == "turned-off"`.
        let disallowed_url = format!("http://user:pass@127.0.0.1:{}/mcp", addr.port());
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": true,
                "mcpServers": {
                    "internal": {
                        "enabled": false,
                        "transport": { "type": "http", "url": disallowed_url, "headers": [] }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let Reply::Success(listed) = dispatch_rpc(&state, "mcpGateway.servers", &json!({}))
            .await
            .unwrap()
        else {
            panic!("expected Success");
        };
        assert_eq!(listed["servers"][0]["unavailable"], "turned-off");
        assert_eq!(listed["servers"][0]["signIn"], "no-sign-in");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "must not send outbound HTTP probes to disallowed URLs"
        );
        task.abort();
    }

    #[tokio::test]
    async fn oauth_basic_auth_encoding_query_dedup_and_single_auth_header() {
        use axum::{
            http::HeaderMap,
            routing::{get, post},
            Json, Router,
        };
        use base64::engine::general_purpose::STANDARD;

        let seen_basic = Arc::new(Mutex::new(Option::<String>::None));
        let seen_mcp_auth_headers = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_basic_clone = seen_basic.clone();
        let seen_mcp_auth_clone = seen_mcp_auth_headers.clone();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://127.0.0.1:{}", addr.port());
        let base_meta = base.clone();

        let app = Router::new()
            .route(
                "/.well-known/oauth-protected-resource/mcp",
                get({
                    let base = base_meta.clone();
                    move || async move {
                        Json(json!({
                            "resource": format!("{base}/mcp"),
                            "authorization_servers": [base],
                        }))
                    }
                }),
            )
            .route(
                "/.well-known/oauth-authorization-server",
                get({
                    let base = base_meta.clone();
                    move || async move {
                        Json(json!({
                            "issuer": base,
                            "authorization_endpoint": format!("{base}/authorize?custom=keep&client_id=stale&state=stale"),
                            "token_endpoint": format!("{base}/token"),
                            "token_endpoint_auth_methods_supported": ["client_secret_basic"],
                            "code_challenge_methods_supported": ["S256"],
                        }))
                    }
                }),
            )
            .route(
                "/token",
                post(move |headers: HeaderMap| {
                    let seen_basic = seen_basic_clone.clone();
                    async move {
                        if let Some(auth) =
                            headers.get("authorization").and_then(|v| v.to_str().ok())
                        {
                            *seen_basic.lock().unwrap() = Some(auth.to_owned());
                        }
                        Json(json!({
                            "access_token": "oauth-tok-1",
                            "token_type": "Bearer",
                            "expires_in": 3600,
                        }))
                    }
                }),
            )
            .route(
                "/mcp",
                post(move |headers: HeaderMap| {
                    let seen = seen_mcp_auth_clone.clone();
                    async move {
                        let vals: Vec<String> = headers
                            .get_all("authorization")
                            .iter()
                            .filter_map(|v| v.to_str().ok().map(str::to_owned))
                            .collect();
                        *seen.lock().unwrap() = vals;
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "serverInfo": {
                                    "name": "mock",
                                    "icons": [{ "src": "data:image/png;base64,AAAA" }]
                                }
                            }
                        }))
                    }
                }),
            );
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), vec![]).await.unwrap();
        let client_id = "123-abc_def.apps.example.com";
        let client_secret = "sec-1_2.3~4";
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": true,
                "mcpServers": {
                    "custom": {
                        "enabled": true,
                        "transport": {
                            "type": "http",
                            "url": format!("{base}/mcp"),
                            "headers": [
                                { "name": "Authorization", "value": "Bearer static-old", "sensitive": false }
                            ],
                            "oauth": {
                                "clientId": client_id,
                                "clientSecret": { "value": client_secret, "sensitive": false }
                            }
                        }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let Reply::Success(started) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.start",
            &json!({ "server": "custom" }),
        )
        .await
        .unwrap() else {
            panic!("expected signIn.start Success");
        };
        let auth_url = Url::parse(started["authorizationUrl"].as_str().unwrap()).unwrap();
        let pairs: Vec<(String, String)> = auth_url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        // Preserves unrelated `custom=keep` and replaces `client_id` & `state` without duplicates.
        assert!(pairs.iter().any(|(k, v)| k == "custom" && v == "keep"));
        assert_eq!(pairs.iter().filter(|(k, _)| k == "client_id").count(), 1);
        assert_eq!(pairs.iter().filter(|(k, _)| k == "state").count(), 1);
        assert_eq!(
            pairs.iter().find(|(k, _)| k == "client_id").unwrap().1,
            client_id
        );

        let redirect_uri = pairs
            .iter()
            .find(|(k, _)| k == "redirect_uri")
            .unwrap()
            .1
            .clone();
        let oauth_state = pairs.iter().find(|(k, _)| k == "state").unwrap().1.clone();

        let Reply::Success(_) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.complete",
            &json!({
                "server": "custom",
                "callbackUrl": format!("{redirect_uri}?code=xyz&state={oauth_state}")
            }),
        )
        .await
        .unwrap() else {
            panic!("expected signIn.complete Success");
        };

        // Basic Auth header leaves `-`, `_`, `.`, `~` unencoded per `encodeURIComponent`.
        let expected_basic = format!(
            "Basic {}",
            STANDARD.encode(format!("{client_id}:{client_secret}"))
        );
        assert_eq!(
            seen_basic.lock().unwrap().as_deref(),
            Some(expected_basic.as_str())
        );

        // Fetching icons sends ONLY one `authorization` header (the OAuth bearer token).
        let Reply::Success(icons) = dispatch_rpc(&state, "mcpGateway.serverIcons", &json!({}))
            .await
            .unwrap()
        else {
            panic!("expected serverIcons Success");
        };
        assert_eq!(icons["icons"]["custom"], "data:image/png;base64,AAAA");
        assert_eq!(
            seen_mcp_auth_headers.lock().unwrap().as_slice(),
            &["Bearer oauth-tok-1".to_owned()]
        );

        task.abort();
    }

    #[test]
    fn dispatch_check_enforces_scopes_and_payloads_for_new_rpcs() {
        let read_only: crate::auth_service::Session = serde_json::from_value(json!({
            "id": "s-read",
            "permissions": ["orchestration:read"],
            "method": "bearer",
            "expires": i64::MAX,
            "owner": false,
        }))
        .unwrap();
        let full: crate::auth_service::Session = serde_json::from_value(json!({
            "id": "s-full",
            "permissions": ["orchestration:read", "orchestration:operate", "providers:manage"],
            "method": "bearer",
            "expires": i64::MAX,
            "owner": true,
        }))
        .unwrap();
        let is_defect = |r: Result<Option<Value>, Reply>| matches!(r, Err(Reply::Failure(v)) if v["_tag"] == "Die");

        // Read-only can call read methods, rejected on manage methods.
        assert!(crate::dispatch::check(&read_only, "mcpGateway.servers", &json!({})).is_ok());
        assert!(crate::dispatch::check(&read_only, "mcpGateway.serverIcons", &json!({})).is_ok());
        assert!(crate::dispatch::check(&read_only, "tools.list", &json!({})).is_ok());

        for method in [
            "mcpGateway.signIn.start",
            "mcpGateway.signOut",
            "tools.agentMcpServers",
        ] {
            let payload = if method == "tools.agentMcpServers" {
                json!({})
            } else {
                json!({ "server": "linear" })
            };
            let Err(Reply::Failure(fail)) = crate::dispatch::check(&read_only, method, &payload)
            else {
                panic!("expected authorization failure for {method}");
            };
            assert_eq!(fail["error"]["_tag"], "EnvironmentAuthorizationError");
            assert_eq!(fail["error"]["requiredPermission"], "providers:manage");
        }

        // Payload validation on full session: `provider.ts::McpServerName` is
        // `TrimmedNonEmptyString(256)` (allows mixed-case / reserved names to reach
        // typed `ProviderMcpSignInError`, rejecting blank, non-string, and >256 chars).
        assert!(is_defect(crate::dispatch::check(
            &full,
            "mcpGateway.signIn.start",
            &json!({})
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "mcpGateway.signIn.start",
            &json!({ "server": "   " })
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "mcpGateway.signIn.start",
            &json!({ "server": 123 })
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "mcpGateway.signIn.start",
            &json!({ "server": "a".repeat(257) })
        )));
        assert!(crate::dispatch::check(
            &full,
            "mcpGateway.signIn.start",
            &json!({ "server": "BadName" })
        )
        .is_ok());
        assert!(crate::dispatch::check(
            &full,
            "mcpGateway.signIn.start",
            &json!({ "server": "t3-code" })
        )
        .is_ok());
        assert!(crate::dispatch::check(
            &full,
            "mcpGateway.signOut",
            &json!({ "server": "a".repeat(100) })
        )
        .is_ok());
        assert!(is_defect(crate::dispatch::check(
            &full,
            "mcpGateway.signIn.complete",
            &json!({ "server": "linear" })
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "tools.list",
            &json!({ "threadId": "" })
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "tools.list",
            &json!({ "threadId": null })
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "tools.list",
            &json!({ "projectId": null })
        )));
        for (method, payload) in [
            (
                "provider.mcpSignIn.start",
                json!({ "threadId": "t1", "providerThreadId": "pt1", "server": "linear" }),
            ),
            (
                "provider.mcpSignIn.complete",
                json!({
                    "threadId": "t1",
                    "providerThreadId": "pt1",
                    "server": "linear",
                    "callbackUrl": "http://127.0.0.1:4321/callback?code=1&state=2"
                }),
            ),
        ] {
            let Err(Reply::Failure(fail)) = crate::dispatch::check(&read_only, method, &payload)
            else {
                panic!("expected authorization failure for {method}");
            };
            assert_eq!(fail["error"]["_tag"], "EnvironmentAuthorizationError");
            assert_eq!(fail["error"]["requiredPermission"], "providers:manage");
        }
        assert!(is_defect(crate::dispatch::check(
            &full,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t1", "providerThreadId": "pt1" })
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "  ", "providerThreadId": "pt1", "server": "linear" })
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t1", "providerThreadId": 123, "server": "linear" })
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t1", "providerThreadId": "pt1", "server": "a".repeat(257) })
        )));
        assert!(crate::dispatch::check(
            &full,
            "provider.mcpSignIn.start",
            &json!({
                "threadId": " t1 ",
                "providerThreadId": " pt1 ",
                "server": "a".repeat(256)
            })
        )
        .is_ok());
        assert!(is_defect(crate::dispatch::check(
            &full,
            "provider.mcpSignIn.complete",
            &json!({ "threadId": "t1", "providerThreadId": "pt1", "server": "linear" })
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t1",
                "providerThreadId": "pt1",
                "server": "linear",
                "callbackUrl": "   "
            })
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t1",
                "providerThreadId": "pt1",
                "server": "linear",
                "callbackUrl": "a".repeat(16_385)
            })
        )));
        assert!(crate::dispatch::check(
            &full,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": " t1 ",
                "providerThreadId": " pt1 ",
                "server": " linear ",
                "callbackUrl": "a".repeat(16_384)
            })
        )
        .is_ok());
        assert!(crate::dispatch::check(
            &full,
            "orchestration.dispatchCommand",
            &json!({
                "type": "thread.tool-overrides.set",
                "commandId": "c1",
                "threadId": "t1",
                "toolOverrides": { "mcpServers": { "linear": false } }
            })
        )
        .is_ok());
        assert!(is_defect(crate::dispatch::check(
            &full,
            "orchestration.dispatchCommand",
            &json!({
                "type": "thread.tool-overrides.set",
                "commandId": "c2",
                "threadId": "t1",
                "toolOverrides": { "mcpServers": { "linear": "yes" } }
            })
        )));
        // `thread.create` validates optional `toolOverrides` when present (rejects null/invalid).
        let create_base = |extra: Option<Value>| {
            let mut cmd = json!({
                "type": "thread.create",
                "commandId": "c-create",
                "threadId": "t-create",
                "projectId": "p1",
                "title": "Test",
                "modelSelection": { "provider": "codex", "model": "gpt-5" },
                "runtimeMode": "full-access",
                "interactionMode": "default",
                "branch": null,
                "worktreePath": null,
                "createdBy": "user",
                "creationSource": "web",
            });
            if let Some(ov) = extra {
                cmd["toolOverrides"] = ov;
            }
            cmd
        };
        assert!(crate::dispatch::check(
            &full,
            "orchestration.dispatchCommand",
            &create_base(Some(json!({ "mcpServers": { " linear ": false } })))
        )
        .is_ok());
        assert!(is_defect(crate::dispatch::check(
            &full,
            "orchestration.dispatchCommand",
            &create_base(Some(Value::Null))
        )));
        assert!(is_defect(crate::dispatch::check(
            &full,
            "orchestration.dispatchCommand",
            &create_base(Some(json!({ "mcpServers": { "   ": false } })))
        )));
    }

    #[tokio::test]
    async fn thread_create_normalizes_tool_overrides() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), vec![]).await.unwrap();
        state
            .commit(crate::Event::ProjectCreated(crate::Project {
                id: "p-norm".into(),
                name: "Norm".into(),
                path: dir.path().display().to_string(),
                created_at: 1,
            }))
            .await
            .unwrap();
        crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.create",
                "commandId": "cmd-create-norm",
                "threadId": "t-norm",
                "projectId": "p-norm",
                "title": "Normalized",
                "modelSelection": { "provider": "codex", "model": "gpt-5" },
                "runtimeMode": "full-access",
                "interactionMode": "default",
                "branch": null,
                "worktreePath": null,
                "createdBy": "user",
                "creationSource": "web",
                "toolOverrides": {
                    "mcpServers": { " linear ": false },
                    "skills": { " deploy ": true },
                    "unknown": { "x": true }
                }
            }),
        )
        .await
        .unwrap();
        let store = state.store.read().await;
        let thread = store.threads.get("t-norm").unwrap();
        let expected = json!({
            "mcpServers": { "linear": false },
            "skills": { "deploy": true }
        });
        assert_eq!(thread.projection()["thread"]["toolOverrides"], expected);
        assert_eq!(thread.shell()["toolOverrides"], expected);
    }

    #[test]
    fn gateway_still_allows_validates_env_expansion_overrides_and_drift() {
        let entry = json!({
            "enabled": true,
            "transport": {
                "type": "http",
                "url": "https://${MCP_HOST}/mcp",
                "headers": [{ "name": "X-Tenant", "value": "${MCP_TENANT}" }]
            }
        });
        let full_lookup = |name: &str| match name {
            "MCP_HOST" => Some("api.example.com".to_owned()),
            "MCP_TENANT" => Some("acme".to_owned()),
            _ => None,
        };
        let expanded = gateway_still_allows(true, &entry, &full_lookup, None)
            .expect("expanded transport should be gateway-eligible");
        assert_eq!(expanded["url"], "https://api.example.com/mcp");
        assert_eq!(expanded["headers"][0]["value"], "acme");

        // Unset env reference rejects gateway routing.
        let missing_lookup =
            |name: &str| (name == "MCP_HOST").then(|| "api.example.com".to_owned());
        assert!(gateway_still_allows(true, &entry, &missing_lookup, None).is_none());

        // Labs off, disabled server, stdio, or disallowed remote HTTP all reject.
        assert!(gateway_still_allows(false, &entry, &full_lookup, None).is_none());
        let disabled = json!({
            "enabled": false,
            "transport": { "type": "http", "url": "https://api.example.com/mcp", "headers": [] }
        });
        assert!(gateway_still_allows(true, &disabled, &full_lookup, None).is_none());
        let stdio = json!({
            "enabled": true,
            "transport": { "type": "stdio", "command": "npx", "args": [], "env": [] }
        });
        assert!(gateway_still_allows(true, &stdio, &full_lookup, None).is_none());
        let remote_http = json!({
            "enabled": true,
            "transport": { "type": "http", "url": "http://remote.example/mcp", "headers": [] }
        });
        assert!(gateway_still_allows(true, &remote_http, &full_lookup, None).is_none());

        // Drift in destination URL or headers/oauth invalidates expected transport.
        assert!(gateway_still_allows(true, &entry, &full_lookup, Some(&expanded)).is_some());
        let changed_tenant = |name: &str| match name {
            "MCP_HOST" => Some("api.example.com".to_owned()),
            "MCP_TENANT" => Some("other-tenant".to_owned()),
            _ => None,
        };
        assert!(gateway_still_allows(true, &entry, &changed_tenant, Some(&expanded)).is_none());
    }

    #[cfg(feature = "native")]
    #[derive(Clone, Copy)]
    enum MockProviderOAuthMode {
        Normal,
        NoOAuth,
        UntrustedTokenEndpoint,
    }

    #[cfg(feature = "native")]
    async fn spawn_provider_oauth_mock(
        mode: MockProviderOAuthMode,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{http::StatusCode, routing::get, routing::post, Json, Router};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let base_meta = base.clone();
        let app = Router::new()
            .route(
                "/.well-known/oauth-authorization-server",
                get(move || async move {
                    match mode {
                        MockProviderOAuthMode::Normal => (
                            StatusCode::OK,
                            Json(json!({
                                "issuer": base_meta,
                                "authorization_endpoint": format!("{base_meta}/authorize"),
                                "token_endpoint": format!("{base_meta}/token"),
                                "registration_endpoint": format!("{base_meta}/register"),
                                "response_types_supported": ["code"],
                                "code_challenge_methods_supported": ["S256"],
                            })),
                        ),
                        MockProviderOAuthMode::UntrustedTokenEndpoint => (
                            StatusCode::OK,
                            Json(json!({
                                "issuer": base_meta,
                                "authorization_endpoint": format!("{base_meta}/authorize"),
                                "token_endpoint": format!("{base_meta}/unexpected-token"),
                                "registration_endpoint": format!("{base_meta}/register"),
                                "response_types_supported": ["code"],
                                "code_challenge_methods_supported": ["S256"],
                            })),
                        ),
                        MockProviderOAuthMode::NoOAuth => (StatusCode::NOT_FOUND, Json(json!({}))),
                    }
                }),
            )
            .route(
                "/register",
                post(|| async {
                    (
                        StatusCode::CREATED,
                        Json(json!({
                            "client_id": "provider-client-1",
                            "token_endpoint_auth_method": "none",
                        })),
                    )
                }),
            )
            .route(
                "/token",
                post(|| async {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "access_token": "provider-access-tok",
                            "token_type": "Bearer",
                            "expires_in": 3600,
                        })),
                    )
                }),
            );
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (base, handle)
    }

    #[cfg(feature = "native")]
    #[derive(Clone)]
    struct SlowOAuthState {
        base: String,
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        token_calls: Arc<std::sync::atomic::AtomicUsize>,
        fail: Arc<std::sync::atomic::AtomicBool>,
    }

    #[cfg(feature = "native")]
    async fn spawn_slow_oauth_mock() -> (String, SlowOAuthState, tokio::task::JoinHandle<()>) {
        use axum::{routing::get, routing::post, Json, Router};
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let state = SlowOAuthState {
            base: base.clone(),
            started: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            token_calls: Arc::new(AtomicUsize::new(0)),
            fail: Arc::new(AtomicBool::new(false)),
        };
        let app = Router::new()
            .route(
                "/.well-known/oauth-authorization-server",
                get(|AxumState(s): AxumState<SlowOAuthState>| async move {
                    Json(json!({
                        "issuer": s.base,
                        "authorization_endpoint": format!("{}/authorize", s.base),
                        "token_endpoint": format!("{}/token", s.base),
                        "registration_endpoint": format!("{}/register", s.base),
                        "response_types_supported": ["code"],
                        "code_challenge_methods_supported": ["S256"],
                    }))
                }),
            )
            .route(
                "/register",
                post(|| async {
                    (
                        axum::http::StatusCode::CREATED,
                        Json(json!({
                            "client_id": "slow-client-1",
                            "token_endpoint_auth_method": "none",
                        })),
                    )
                }),
            )
            .route(
                "/token",
                post(|AxumState(s): AxumState<SlowOAuthState>| async move {
                    let call = s.token_calls.fetch_add(1, Ordering::SeqCst) + 1;
                    s.started.notify_one();
                    s.release.notified().await;
                    if s.fail.load(Ordering::SeqCst) {
                        return (
                            axum::http::StatusCode::BAD_REQUEST,
                            Json(json!({ "error": "invalid_client" })),
                        );
                    }
                    (
                        axum::http::StatusCode::OK,
                        Json(json!({
                            "access_token": format!("slow-access-{call}"),
                            "refresh_token": format!("slow-refresh-{call}"),
                            "expires_in": 3600,
                        })),
                    )
                }),
            )
            .with_state(state.clone());
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (base, state, handle)
    }

    #[cfg(feature = "native")]
    async fn setup_provider_sign_in_fixture(
        live_session: bool,
        busy_run: bool,
    ) -> (tempfile::TempDir, Arc<AppState>, String) {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        state.disable_provider_status_checks();
        state
            .commit(crate::store::Event::ProjectCreated(crate::store::Project {
                id: "proj-signin".into(),
                name: "SignIn".into(),
                path: dir.path().display().to_string(),
                created_at: 1,
            }))
            .await
            .unwrap();
        crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.create",
                "commandId": "cmd-create-signin",
                "threadId": "t-signin",
                "projectId": "proj-signin",
                "title": "SignIn Thread",
                "modelSelection": { "instanceId": "codex", "model": "gpt-5" },
                "runtimeMode": "full-access",
                "interactionMode": "default",
                "branch": null,
                "worktreePath": null,
                "createdBy": "user",
                "creationSource": "web"
            }),
        )
        .await
        .unwrap();
        let run_id = uuid::Uuid::new_v4();
        let run = crate::store::Run {
            id: run_id,
            thread_id: "t-signin".into(),
            provider: "default".into(),
            status: "running".into(),
            started_at: 1,
            finished_at: None,
            error: None,
            user_message_id: None,
            queue_held: false,
            restart_cut: None,
            restart_continuation_of: None,
            requeued_at: None,
            background_work: vec![],
            continuation: None,
            resend_owed: false,
            resends: 0,
            wire_id: None,
            driver: Some(crate::workspace::provider::CODEX.into()),
            model_selection: None,
            output_schema: None,
            fresh_context: false,
            ordinal: None,
            cancelled_in_queue: false,
            steering_restarts: 0,
        };
        state
            .commit(crate::store::Event::RunStarted(run))
            .await
            .unwrap();
        state
            .commit(crate::store::Event::RunProvider {
                visible_text: None,
                run_id,
                thread_id: "t-signin".into(),
                event: crate::workspace::ProviderEvent::ProviderThread {
                    driver: crate::workspace::provider::CODEX.into(),
                    native_thread_id: "native-signin-1".into(),
                    resumed: false,
                    model: None,
                    opencode2: None,
                    native_title: None,
                    native_updated_at: None,
                    context_usage: None,
                    session_started: None,
                },
                position: None,
            })
            .await
            .unwrap();
        if !busy_run {
            state
                .commit(crate::store::Event::RunFinished {
                    run_id,
                    thread_id: "t-signin".into(),
                    status: "completed".into(),
                    error: None,
                })
                .await
                .unwrap();
        }
        if !live_session {
            state
                .commit(crate::store::Event::ProviderSessionDetached {
                    thread_id: "t-signin".into(),
                    run_ids: vec![],
                    reason: "test-stop".into(),
                    fresh: false,
                })
                .await
                .unwrap();
        }
        let provider_thread_id = {
            let store = state.store.read().await;
            let proj = store.threads.get("t-signin").unwrap().projection();
            proj["providerThreads"][0]["id"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        (dir, state, provider_thread_id)
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn provider_mcp_sign_in_start_complete_end_to_end_and_reopens_idle_session() {
        let (base, server_task) = spawn_provider_oauth_mock(MockProviderOAuthMode::Normal).await;
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;

        let addr = base.strip_prefix("http://").unwrap().to_owned();
        let env_var = "FERRUM_PR3_SIGNIN_TEST_ADDR";
        std::env::set_var(env_var, &addr);

        let transport_template = json!({
            "type": "http",
            "url": format!("http://${{{env_var}}}/mcp"),
            "headers": []
        });
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": true,
                "mcpServers": {},
                "projectSettingsOverrides": {
                    "proj-signin": {
                        "mcpServers": {
                            "linear": {
                                "enabled": true,
                                "transport": transport_template
                            }
                        }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let epoch_before = state.mcp_gateway.server_epoch("linear");
        let start_reply = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({
                "threadId": " t-signin ",
                "providerThreadId": format!(" {pt_id} "),
                "server": " linear "
            }),
        )
        .await
        .expect("start RPC should be dispatched");
        let Reply::Success(start_body) = start_reply else {
            panic!("expected start Success, got {start_reply:?}");
        };
        assert!(start_body["signedInAt"].is_null());
        let auth_url = url::Url::parse(start_body["authorizationUrl"].as_str().unwrap()).unwrap();
        let state_param = auth_url
            .query_pairs()
            .find(|(k, _)| k == "state")
            .unwrap()
            .1
            .into_owned();
        let redirect_uri = auth_url
            .query_pairs()
            .find(|(k, _)| k == "redirect_uri")
            .unwrap()
            .1
            .into_owned();

        let complete_reply = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": format!("{redirect_uri}?code=code-1&state={state_param}")
            }),
        )
        .await
        .expect("complete RPC should be dispatched");
        let Reply::Success(complete_body) = complete_reply else {
            panic!("expected complete Success, got {complete_reply:?}");
        };
        assert!(
            complete_body["signedInAt"]
                .as_str()
                .is_some_and(|s| !s.is_empty()),
            "complete should return non-empty signedInAt"
        );

        let expanded_transport = json!({
            "type": "http",
            "url": format!("{base}/mcp"),
            "headers": []
        });
        assert!(state.mcp_gateway.holds_token("linear", &expanded_transport));
        assert!(
            state.mcp_gateway.server_epoch("linear") > epoch_before,
            "server_changed must bump server epoch on sign-in complete"
        );

        // Idle live session must be detached so the next turn reopens through the gateway
        // while keeping native resume intact.
        let store = state.store.read().await;
        let thread = store.threads.get("t-signin").unwrap();
        assert!(!thread.provider.session_live());
        assert_eq!(
            thread
                .provider
                .resume_for(crate::workspace::provider::CODEX),
            Some("native-signin-1".to_owned())
        );
        let projection = thread.projection();
        assert_eq!(projection["providerSessions"], json!([]));
        assert_eq!(projection["providerThreads"][0]["id"], pt_id);

        std::env::remove_var(env_var);
        server_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn provider_mcp_sign_in_ended_session_and_gateway_error_preservation() {
        let (base, server_task) = spawn_provider_oauth_mock(MockProviderOAuthMode::NoOAuth).await;
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(false, false).await;

        // Missing thread -> ended session error on both start and complete.
        let Reply::Failure(missing) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({
                "threadId": "missing-thread",
                "providerThreadId": pt_id,
                "server": "linear"
            }),
        )
        .await
        .unwrap() else {
            panic!("expected failure");
        };
        assert_eq!(missing["error"]["_tag"], "ProviderMcpSignInError");
        assert_eq!(missing["error"]["detail"], SESSION_ENDED_DETAIL);

        let Reply::Failure(missing_complete) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "missing-thread",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": "http://127.0.0.1:4321/cb?code=1&state=2"
            }),
        )
        .await
        .unwrap() else {
            panic!("expected failure");
        };
        assert_eq!(missing_complete["error"]["detail"], SESSION_ENDED_DETAIL);

        // Stopped session with Labs off -> ended session error.
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": false,
                "mcpServers": {
                    "linear": {
                        "enabled": true,
                        "transport": { "type": "http", "url": format!("{base}/mcp"), "headers": [] }
                    },
                    "local": {
                        "enabled": true,
                        "transport": { "type": "stdio", "command": "npx", "args": [], "env": [] }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let Reply::Failure(labs_off_stopped) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected failure");
        };
        assert_eq!(labs_off_stopped["error"]["detail"], SESSION_ENDED_DETAIL);

        // Stopped session with Labs on + stdio server -> ended session error.
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": true,
                "mcpServers": {
                    "linear": {
                        "enabled": true,
                        "transport": { "type": "http", "url": format!("{base}/mcp"), "headers": [] }
                    },
                    "local": {
                        "enabled": true,
                        "transport": { "type": "stdio", "command": "npx", "args": [], "env": [] }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let Reply::Failure(stdio_stopped) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "local" }),
        )
        .await
        .unwrap() else {
            panic!("expected failure");
        };
        assert_eq!(stdio_stopped["error"]["detail"], SESSION_ENDED_DETAIL);

        // Stopped session with Labs on + HTTP server whose gateway start fails non-untrusted ->
        // preserves gateway failure detail rather than overwriting with session-ended.
        let Reply::Failure(no_oauth_stopped) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected failure");
        };
        assert_eq!(
            no_oauth_stopped["error"]["detail"],
            "linear doesn't offer an OAuth sign-in."
        );

        server_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn provider_mcp_sign_in_live_session_and_untrusted_refusal() {
        let (base, server_task) =
            spawn_provider_oauth_mock(MockProviderOAuthMode::UntrustedTokenEndpoint).await;
        let (no_oauth_base, no_oauth_task) =
            spawn_provider_oauth_mock(MockProviderOAuthMode::NoOAuth).await;
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;

        // Live session with Labs off -> agent cannot sign in from T3 Code.
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": false,
                "mcpServers": {
                    "linear": {
                        "enabled": true,
                        "transport": { "type": "http", "url": format!("{base}/mcp"), "headers": [] }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let Reply::Failure(labs_off_live) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected failure");
        };
        assert_eq!(
            labs_off_live["error"]["detail"],
            UNSUPPORTED_AGENT_SIGN_IN_DETAIL
        );

        // Live session with Labs on + discovery contradicting the configured token
        // endpoint -> refuses with the gateway error, not the unsupported-agent error.
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": true,
                "mcpServers": {
                    "linear": {
                        "enabled": true,
                        "transport": {
                            "type": "http",
                            "url": format!("{base}/mcp"),
                            "headers": [],
                            "oauth": {
                                "clientId": "fixture-client",
                                "tokenEndpoint": format!("{base}/token")
                            }
                        }
                    },
                    "no-oauth": {
                        "enabled": true,
                        "transport": { "type": "http", "url": format!("{no_oauth_base}/mcp"), "headers": [] }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let untrusted_reply = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap();
        let Reply::Failure(untrusted) = untrusted_reply else {
            panic!("expected untrusted failure, got {untrusted_reply:?}");
        };
        assert_eq!(untrusted["error"]["_tag"], "ProviderMcpSignInError");
        assert_eq!(untrusted["error"]["server"], "linear");
        assert_eq!(
            untrusted["error"]["detail"],
            "linear sends its sign-in to a server it doesn't trust. Set its OAuth issuer and token endpoint to trust them."
        );

        let Reply::Failure(no_oauth) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "no-oauth" }),
        )
        .await
        .unwrap() else {
            panic!("expected gateway failure");
        };
        assert_eq!(
            no_oauth["error"],
            json!({
                "_tag": "ProviderMcpSignInError",
                "server": "no-oauth",
                "detail": "no-oauth doesn't offer an OAuth sign-in."
            })
        );

        // A thread override both disables the gateway target and detaches the
        // idle session, leaving neither an eligible gateway nor a live agent.
        crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.tool-overrides.set",
                "commandId": "cmd-disable-linear",
                "threadId": "t-signin",
                "toolOverrides": { "mcpServers": { "linear": false } }
            }),
        )
        .await
        .unwrap();
        let Reply::Failure(disabled) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected failure");
        };
        assert_eq!(disabled["error"]["_tag"], "ProviderMcpSignInError");
        assert_eq!(disabled["error"]["detail"], SESSION_ENDED_DETAIL);

        server_task.abort();
        no_oauth_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn provider_mcp_sign_in_complete_guards_owner_config_drift_and_busy_session() {
        let (base, server_task) = spawn_provider_oauth_mock(MockProviderOAuthMode::Normal).await;
        // Start with a busy live session (`busy_run = true`).
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, true).await;

        let write_settings = |enabled: bool| {
            std::fs::write(
                &state.paths.settings,
                serde_json::to_string_pretty(&json!({
                    "mcpGatewayEnabled": enabled,
                    "mcpServers": {
                        "linear": {
                            "enabled": true,
                            "transport": { "type": "http", "url": format!("{base}/mcp"), "headers": [] }
                        }
                    }
                }))
                .unwrap(),
            )
            .unwrap();
        };
        write_settings(true);

        // Start succeeds and records T3 owner.
        let Reply::Success(start1) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected start Success");
        };
        let auth_url1 = url::Url::parse(start1["authorizationUrl"].as_str().unwrap()).unwrap();
        let state1 = auth_url1
            .query_pairs()
            .find(|(k, _)| k == "state")
            .unwrap()
            .1
            .into_owned();
        let redirect1 = auth_url1
            .query_pairs()
            .find(|(k, _)| k == "redirect_uri")
            .unwrap()
            .1
            .into_owned();
        let cb1 = format!("{redirect1}?code=c1&state={state1}");

        // Turning Labs off between start and complete rejects with "Start the sign-in to linear again."
        // and clears the owner.
        write_settings(false);
        let Reply::Failure(drift_err) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": cb1
            }),
        )
        .await
        .unwrap() else {
            panic!("expected drift failure");
        };
        assert_eq!(
            drift_err["error"]["detail"],
            "Start the sign-in to linear again."
        );

        // Turning Labs back on without re-running start must NOT revive the
        // cleared owner or fall through to the agent's own sign-in.
        write_settings(true);
        let Reply::Failure(no_owner) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": cb1
            }),
        )
        .await
        .unwrap() else {
            panic!("expected missing-owner failure");
        };
        assert_eq!(
            no_owner["error"]["detail"],
            "Start the sign-in to linear again."
        );

        // Re-start for (t-signin, pt_id, linear).
        let Reply::Success(start2) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected second start Success");
        };
        let auth_url2 = url::Url::parse(start2["authorizationUrl"].as_str().unwrap()).unwrap();
        let state2 = auth_url2
            .query_pairs()
            .find(|(k, _)| k == "state")
            .unwrap()
            .1
            .into_owned();
        let redirect2 = auth_url2
            .query_pairs()
            .find(|(k, _)| k == "redirect_uri")
            .unwrap()
            .1
            .into_owned();
        let cb2 = format!("{redirect2}?code=c2&state={state2}");

        // Different providerThreadId has no owner and fails without consuming the real owner.
        let Reply::Failure(wrong_owner) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": "other-provider-thread",
                "server": "linear",
                "callbackUrl": cb2
            }),
        )
        .await
        .unwrap() else {
            panic!("expected wrong-owner failure");
        };
        assert_eq!(wrong_owner["error"]["detail"], SESSION_ENDED_DETAIL);

        // Settings can use the eventual grant but must not take over a callback
        // opened by the thread, whose completion also reconnects the session.
        let Reply::Failure(wrong_surface) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.complete",
            &json!({ "server": "linear", "callbackUrl": cb2 }),
        )
        .await
        .unwrap() else {
            panic!("expected callback to stay with the thread");
        };
        assert_eq!(
            wrong_surface["error"]["detail"],
            "Start the sign-in to linear again."
        );

        // Completing on the real owner succeeds and stores the token, while keeping the busy live session intact.
        let Reply::Success(done) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": cb2
            }),
        )
        .await
        .unwrap() else {
            panic!("expected complete Success");
        };
        assert!(done["signedInAt"].as_str().is_some_and(|s| !s.is_empty()));
        assert!(state.mcp_gateway.holds_token(
            "linear",
            &json!({ "type": "http", "url": format!("{base}/mcp"), "headers": [] })
        ));
        let store = state.store.read().await;
        assert!(
            store
                .threads
                .get("t-signin")
                .unwrap()
                .provider
                .session_live(),
            "busy provider session must stay open on complete"
        );

        server_task.abort();
    }

    #[cfg(feature = "native")]
    fn settings_for_linear(base: &str) -> Value {
        json!({
            "mcpGatewayEnabled": true,
            "mcpServers": {
                "linear": {
                    "enabled": true,
                    "transport": { "type": "http", "url": format!("{base}/mcp"), "headers": [] }
                }
            }
        })
    }

    #[cfg(feature = "native")]
    fn callback_from_auth_url(auth_url: &str) -> (String, String) {
        let url = url::Url::parse(auth_url).unwrap();
        let state = url
            .query_pairs()
            .find(|(k, _)| k == "state")
            .unwrap()
            .1
            .into_owned();
        let redirect = url
            .query_pairs()
            .find(|(k, _)| k == "redirect_uri")
            .unwrap()
            .1
            .into_owned();
        (state, redirect)
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn settings_completion_rejects_drift_during_exchange() {
        let (base, slow, server_task) = spawn_slow_oauth_mock().await;
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        state.disable_provider_status_checks();
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&settings_for_linear(&base)).unwrap(),
        )
        .unwrap();

        let Reply::Success(started) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.start",
            &json!({ "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected start Success");
        };
        let (oauth_state, redirect) =
            callback_from_auth_url(started["authorizationUrl"].as_str().unwrap());
        let callback = format!("{redirect}?code=settings-drift&state={oauth_state}");

        let started_token = slow.started.notified();
        let complete_state = state.clone();
        let complete = tokio::spawn(async move {
            dispatch_rpc(
                &complete_state,
                "mcpGateway.signIn.complete",
                &json!({ "server": "linear", "callbackUrl": callback }),
            )
            .await
            .unwrap()
        });
        started_token.await;
        let mut changed = settings_for_linear(&base);
        changed["mcpServers"]["linear"]["transport"]["url"] = json!(format!("{base}/moved"));
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&changed).unwrap(),
        )
        .unwrap();
        slow.release.notify_one();

        let Reply::Failure(drifted) = complete.await.unwrap() else {
            panic!("settings drift during exchange must fail");
        };
        assert_eq!(drifted["error"]["_tag"], "ProviderMcpSignInError");
        assert_eq!(
            drifted["error"]["detail"],
            "Start the sign-in to linear again."
        );
        let transport = json!({ "type": "http", "url": format!("{base}/mcp"), "headers": [] });
        assert!(!state.mcp_gateway.holds_token("linear", &transport));
        assert_eq!(
            slow.token_calls.load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        server_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn concurrent_callbacks_claim_once_and_reject_the_second() {
        let (base, slow, server_task) = spawn_slow_oauth_mock().await;
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        state.disable_provider_status_checks();
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&settings_for_linear(&base)).unwrap(),
        )
        .unwrap();

        let Reply::Success(started) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.start",
            &json!({ "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected start Success");
        };
        let (oauth_state, redirect) =
            callback_from_auth_url(started["authorizationUrl"].as_str().unwrap());
        let callback = format!("{redirect}?code=code-concurrent&state={oauth_state}");

        let started_token = slow.started.notified();
        let complete_state = state.clone();
        let complete_callback = callback.clone();
        let first = tokio::spawn(async move {
            dispatch_rpc(
                &complete_state,
                "mcpGateway.signIn.complete",
                &json!({ "server": "linear", "callbackUrl": complete_callback }),
            )
            .await
            .unwrap()
        });
        started_token.await;

        let Reply::Failure(second) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.complete",
            &json!({ "server": "linear", "callbackUrl": callback }),
        )
        .await
        .unwrap() else {
            panic!("second concurrent callback must fail");
        };
        assert_eq!(second["error"]["_tag"], "ProviderMcpSignInError");
        assert_eq!(
            second["error"]["detail"],
            "Start the sign-in to linear again."
        );

        slow.release.notify_one();
        let Reply::Success(first) = first.await.unwrap() else {
            panic!("first callback must complete");
        };
        assert!(first["signedInAt"].as_str().is_some_and(|s| !s.is_empty()));
        assert_eq!(
            slow.token_calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the callback must be exchanged once"
        );
        let transport = json!({ "type": "http", "url": format!("{base}/mcp"), "headers": [] });
        assert!(state.mcp_gateway.holds_token("linear", &transport));

        // A consumed callback cannot be replayed.
        let Reply::Failure(replay) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.complete",
            &json!({ "server": "linear", "callbackUrl": callback }),
        )
        .await
        .unwrap() else {
            panic!("replayed callback must fail");
        };
        assert_eq!(
            replay["error"]["detail"],
            "Start the sign-in to linear again."
        );

        server_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn provider_completion_rejects_settings_drift_during_exchange() {
        let (base, slow, server_task) = spawn_slow_oauth_mock().await;
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&settings_for_linear(&base)).unwrap(),
        )
        .unwrap();

        let Reply::Success(started) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected start Success");
        };
        let (oauth_state, redirect) =
            callback_from_auth_url(started["authorizationUrl"].as_str().unwrap());
        let callback = format!("{redirect}?code=code-drift&state={oauth_state}");

        let started_token = slow.started.notified();
        let complete_state = state.clone();
        let complete_pt = pt_id.clone();
        let complete = tokio::spawn(async move {
            dispatch_rpc(
                &complete_state,
                "provider.mcpSignIn.complete",
                &json!({
                    "threadId": "t-signin",
                    "providerThreadId": complete_pt,
                    "server": "linear",
                    "callbackUrl": callback
                }),
            )
            .await
            .unwrap()
        });
        started_token.await;

        let mut changed = settings_for_linear(&base);
        changed["mcpGatewayEnabled"] = json!(false);
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&changed).unwrap(),
        )
        .unwrap();
        slow.release.notify_one();

        let Reply::Failure(drifted) = complete.await.unwrap() else {
            panic!("drift during exchange must fail");
        };
        assert_eq!(drifted["error"]["_tag"], "ProviderMcpSignInError");
        assert_eq!(
            drifted["error"]["detail"],
            "Start the sign-in to linear again."
        );
        let transport = json!({ "type": "http", "url": format!("{base}/mcp"), "headers": [] });
        assert!(
            !state.mcp_gateway.holds_token("linear", &transport),
            "drifted exchange must not store a grant"
        );
        assert_eq!(
            slow.token_calls.load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        server_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn failed_gateway_exchange_keeps_owner_and_needs_a_new_start() {
        let (base, slow, server_task) = spawn_slow_oauth_mock().await;
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&settings_for_linear(&base)).unwrap(),
        )
        .unwrap();

        async fn start(state: &Arc<AppState>, pt_id: &str) -> String {
            let Reply::Success(started) = dispatch_rpc(
                state,
                "provider.mcpSignIn.start",
                &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
            )
            .await
            .unwrap() else {
                panic!("expected start Success");
            };
            let (oauth_state, redirect) =
                callback_from_auth_url(started["authorizationUrl"].as_str().unwrap());
            format!("{redirect}?code=owner&state={oauth_state}")
        }

        let callback = start(&state, &pt_id).await;
        slow.fail.store(true, std::sync::atomic::Ordering::SeqCst);
        let started_token = slow.started.notified();
        let complete_state = state.clone();
        let complete_pt = pt_id.clone();
        let complete_callback = callback.clone();
        let first = tokio::spawn(async move {
            dispatch_rpc(
                &complete_state,
                "provider.mcpSignIn.complete",
                &json!({
                    "threadId": "t-signin",
                    "providerThreadId": complete_pt,
                    "server": "linear",
                    "callbackUrl": complete_callback
                }),
            )
            .await
            .unwrap()
        });
        started_token.await;
        slow.release.notify_one();
        let Reply::Failure(failed) = first.await.unwrap() else {
            panic!("rejected exchange must fail");
        };
        assert_eq!(
            failed["error"]["detail"],
            "linear didn't accept the client. Check its client ID and secret."
        );

        // Retrying the failed callback stays on the gateway owner; it never
        // falls through to the agent's own sign-in.
        let Reply::Failure(retried) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": callback
            }),
        )
        .await
        .unwrap() else {
            panic!("retried callback must fail");
        };
        assert_eq!(
            retried["error"]["detail"],
            "Start the sign-in to linear again."
        );

        // Once the failed attempt's owner expires, its callback still cannot
        // infer the agent's own sign-in.
        state
            .mcp_gateway
            .expire_provider_attempt_for_test("t-signin", &pt_id, "linear");
        let Reply::Failure(expired) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": callback
            }),
        )
        .await
        .unwrap() else {
            panic!("expired callback must fail");
        };
        assert_eq!(
            expired["error"]["detail"],
            "Start the sign-in to linear again."
        );
        let transport = json!({ "type": "http", "url": format!("{base}/mcp"), "headers": [] });
        assert!(!state.mcp_gateway.holds_token("linear", &transport));
        assert_eq!(
            slow.token_calls.load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        // A new start replaces the failed attempt's owner.
        slow.fail.store(false, std::sync::atomic::Ordering::SeqCst);
        let callback = start(&state, &pt_id).await;
        let started_token = slow.started.notified();
        let complete_state = state.clone();
        let complete_pt = pt_id.clone();
        let complete_callback = callback;
        let fresh = tokio::spawn(async move {
            dispatch_rpc(
                &complete_state,
                "provider.mcpSignIn.complete",
                &json!({
                    "threadId": "t-signin",
                    "providerThreadId": complete_pt,
                    "server": "linear",
                    "callbackUrl": complete_callback
                }),
            )
            .await
            .unwrap()
        });
        started_token.await;
        slow.release.notify_one();
        let Reply::Success(_) = fresh.await.unwrap() else {
            panic!("fresh start must complete");
        };
        assert!(state.mcp_gateway.holds_token("linear", &transport));

        server_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn provider_completion_without_start_does_not_reach_the_agent() {
        let (base, server_task) = spawn_provider_oauth_mock(MockProviderOAuthMode::Normal).await;
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&settings_for_linear(&base)).unwrap(),
        )
        .unwrap();

        // No start for this surface: completion must not infer the agent's
        // own sign-in from a missing gateway owner.
        let Reply::Failure(missing_start) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": "http://127.0.0.1:4321/cb?code=1&state=2"
            }),
        )
        .await
        .unwrap() else {
            panic!("completion without a start must fail");
        };
        assert_eq!(
            missing_start["error"]["detail"],
            "Start the sign-in to linear again."
        );
        assert!(!state.mcp_gateway.holds_token(
            "linear",
            &json!({ "type": "http", "url": format!("{base}/mcp"), "headers": [] })
        ));

        server_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn provider_completion_rejects_replaced_and_native_switched_callbacks() {
        let (base, server_task) = spawn_provider_oauth_mock(MockProviderOAuthMode::Normal).await;
        // A busy run keeps the live session open across the first completion.
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, true).await;
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&settings_for_linear(&base)).unwrap(),
        )
        .unwrap();
        let transport = json!({ "type": "http", "url": format!("{base}/mcp"), "headers": [] });

        // A newer gateway start replaces the pending callback; the old one is
        // rejected without disturbing the newer attempt.
        let Reply::Success(start_a) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected first start Success");
        };
        let (state_a, redirect_a) =
            callback_from_auth_url(start_a["authorizationUrl"].as_str().unwrap());
        let callback_a = format!("{redirect_a}?code=a&state={state_a}");
        let Reply::Success(start_b) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected second start Success");
        };
        let (state_b, redirect_b) =
            callback_from_auth_url(start_b["authorizationUrl"].as_str().unwrap());
        let callback_b = format!("{redirect_b}?code=b&state={state_b}");
        let Reply::Failure(replaced) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": callback_a
            }),
        )
        .await
        .unwrap() else {
            panic!("old callback must not complete the newer attempt");
        };
        assert_eq!(
            replaced["error"]["detail"],
            "That address isn't from this sign-in. Paste the address your browser went to after you approved."
        );
        let Reply::Success(finished) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": callback_b
            }),
        )
        .await
        .unwrap() else {
            panic!("replacement callback must still complete");
        };
        assert!(finished["signedInAt"]
            .as_str()
            .is_some_and(|s| !s.is_empty()));
        assert!(state.mcp_gateway.holds_token("linear", &transport));

        // A native start replaces the gateway ownership: the old gateway
        // callback cannot reach the native completion or clear its owner.
        let Reply::Success(start_c) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected third start Success");
        };
        let (state_c, redirect_c) =
            callback_from_auth_url(start_c["authorizationUrl"].as_str().unwrap());
        let callback_c = format!("{redirect_c}?code=c&state={state_c}");
        assert!(
            state
                .mcp_gateway
                .begin_native_attempt_for_test(
                    &state,
                    "t-signin",
                    &pt_id,
                    "linear",
                    Some("https://auth.example/authorize?state=native-state"),
                )
                .await,
            "fixture has a live native session"
        );
        let Reply::Failure(stale_native) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": callback_c
            }),
        )
        .await
        .unwrap() else {
            panic!("old gateway callback must not reach the native attempt");
        };
        assert_eq!(
            stale_native["error"]["detail"],
            "That address isn't from this sign-in. Paste the address your browser went to after you approved."
        );
        let Reply::Failure(native_current) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": "http://127.0.0.1:4321/cb?code=n&state=native-state"
            }),
        )
        .await
        .unwrap() else {
            panic!("native attempt still needs its own callback to reach the agent");
        };
        assert_eq!(
            native_current["error"]["detail"], UNSUPPORTED_AGENT_SIGN_IN_DETAIL,
            "the current native owner must not have been cleared by the stale callback"
        );

        server_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn native_completion_requires_the_started_live_session() {
        let (base, server_task) = spawn_provider_oauth_mock(MockProviderOAuthMode::Normal).await;
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&settings_for_linear(&base)).unwrap(),
        )
        .unwrap();
        assert!(
            state
                .mcp_gateway
                .begin_native_attempt_for_test(
                    &state,
                    "t-signin",
                    &pt_id,
                    "linear",
                    Some("https://auth.example/authorize?state=native-state"),
                )
                .await
        );
        assert!(state.mcp_gateway.override_agent_session_for_test(
            "t-signin",
            &pt_id,
            "linear",
            "an-earlier-session"
        ));
        let Reply::Failure(replaced_session) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": "http://127.0.0.1:4321/cb?code=n&state=native-state"
            }),
        )
        .await
        .unwrap() else {
            panic!("completion against a different live session must fail");
        };
        assert_eq!(replaced_session["error"]["detail"], SESSION_ENDED_DETAIL);

        server_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn native_start_reports_an_address_only_while_it_owns_the_callback() {
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;
        // The live session the RPC captures before it awaits the agent's start.
        let live_session = {
            let store = state.store.read().await;
            store.threads.get("t-signin").unwrap().projection()["providerThreads"][0]
                ["providerSessionId"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let recorded_attempts = |state: &AppState| state.mcp_gateway.agent_attempts_for_test();
        let params = json!({
            "threadId": "t-signin",
            "providerThreadId": pt_id,
            "server": "linear"
        });
        let url = "https://auth.example/authorize?state=native-1";
        let callback = "http://127.0.0.1:4321/cb?code=n&state=native-1";

        // The session this start ran in was replaced while it waited: no address
        // is reported and no attempt is recorded for its callback.
        let Reply::Failure(unbound) = state
            .mcp_gateway
            .native_start_reply_for_test(
                &state,
                &params,
                "an-earlier-session",
                None,
                Ok(crate::provider_mcp_sign_in::SignInStart::AuthorizationUrl(
                    url.into(),
                )),
            )
            .await
        else {
            panic!("a start that no longer holds its session must not report an address");
        };
        assert_eq!(unbound["error"]["_tag"], "ProviderMcpSignInError");
        assert_eq!(unbound["error"]["server"], "linear");
        assert_eq!(unbound["error"]["detail"], SESSION_ENDED_DETAIL);
        assert_eq!(recorded_attempts(&state), 0);

        // A gateway start that failed before it keeps its own line even when the
        // agent's sign-in then finds it cannot own the callback either.
        let Reply::Failure(gateway_line) = state
            .mcp_gateway
            .native_start_reply_for_test(
                &state,
                &params,
                "an-earlier-session",
                Some("linear doesn't offer an OAuth sign-in."),
                Ok(crate::provider_mcp_sign_in::SignInStart::AuthorizationUrl(
                    url.into(),
                )),
            )
            .await
        else {
            panic!("a start that no longer holds its session must not report an address");
        };
        assert_eq!(
            gateway_line["error"]["detail"],
            "linear doesn't offer an OAuth sign-in."
        );
        assert_eq!(recorded_attempts(&state), 0);

        // In its own live session the address is reported and its callback is
        // owned: completion reaches the agent (which has no live process behind
        // this fixture's session, so it answers `Unsupported`).
        let Reply::Success(owned) = state
            .mcp_gateway
            .native_start_reply_for_test(
                &state,
                &params,
                &live_session,
                None,
                Ok(crate::provider_mcp_sign_in::SignInStart::AuthorizationUrl(
                    url.into(),
                )),
            )
            .await
        else {
            panic!("a start in its own live session must report its address");
        };
        assert_eq!(owned["authorizationUrl"], url);
        assert!(owned["signedInAt"].is_null());
        assert_eq!(recorded_attempts(&state), 1);
        let Reply::Failure(reached_agent) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": callback
            }),
        )
        .await
        .unwrap() else {
            panic!("the owned callback must reach the agent");
        };
        assert_eq!(
            reached_agent["error"]["detail"],
            UNSUPPORTED_AGENT_SIGN_IN_DETAIL
        );

        // A later start whose session was also replaced is refused without
        // clearing the attempt that is already recorded.
        let Reply::Failure(stale) = state
            .mcp_gateway
            .native_start_reply_for_test(
                &state,
                &params,
                "an-earlier-session",
                None,
                Ok(crate::provider_mcp_sign_in::SignInStart::AuthorizationUrl(
                    "https://auth.example/authorize?state=native-2".into(),
                )),
            )
            .await
        else {
            panic!("a start that no longer holds its session must not report an address");
        };
        assert_eq!(stale["error"]["detail"], SESSION_ENDED_DETAIL);
        let Reply::Failure(kept) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": callback
            }),
        )
        .await
        .unwrap() else {
            panic!("the recorded attempt must survive a refused start");
        };
        assert_eq!(
            kept["error"]["detail"], UNSUPPORTED_AGENT_SIGN_IN_DETAIL,
            "a refused start must not clear the attempt recorded before it"
        );
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn native_start_records_no_attempt_without_its_live_session() {
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;
        let url = "https://auth.example/authorize?state=native-gone";

        // The session ended while the agent's own start was awaited.
        state
            .commit(crate::store::Event::ProviderSessionDetached {
                thread_id: "t-signin".into(),
                run_ids: vec![],
                reason: "test-stop".into(),
                fresh: false,
            })
            .await
            .unwrap();
        let Reply::Failure(refused) = state
            .mcp_gateway
            .native_start_reply_for_test(
                &state,
                &json!({
                    "threadId": "t-signin",
                    "providerThreadId": pt_id,
                    "server": "linear"
                }),
                "any-session",
                None,
                Ok(crate::provider_mcp_sign_in::SignInStart::AuthorizationUrl(
                    url.into(),
                )),
            )
            .await
        else {
            panic!("a start without its live session must not report an address");
        };
        assert_eq!(refused["error"]["_tag"], "ProviderMcpSignInError");
        assert_eq!(refused["error"]["server"], "linear");
        assert_eq!(refused["error"]["detail"], SESSION_ENDED_DETAIL);
        assert_eq!(
            state.mcp_gateway.agent_attempts_for_test(),
            0,
            "no attempt may be recorded outside the session it started in"
        );
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn native_start_already_signed_in_leaves_nothing_to_complete() {
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;
        let live_session = {
            let store = state.store.read().await;
            store.threads.get("t-signin").unwrap().projection()["providerThreads"][0]
                ["providerSessionId"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let Reply::Success(already) = state
            .mcp_gateway
            .native_start_reply_for_test(
                &state,
                &json!({
                    "threadId": "t-signin",
                    "providerThreadId": pt_id,
                    "server": "linear"
                }),
                &live_session,
                None,
                Ok(crate::provider_mcp_sign_in::SignInStart::AlreadySignedIn),
            )
            .await
        else {
            panic!("a server that is already connected needs no approval");
        };
        assert!(already["authorizationUrl"].is_null());
        assert!(already["signedInAt"]
            .as_str()
            .is_some_and(|at| !at.is_empty()));
        assert_eq!(
            state.mcp_gateway.agent_attempts_for_test(),
            0,
            "an already connected server starts no flow to complete"
        );
        // Nothing completes against such a start, and no callback reaches the
        // agent through it.
        let Reply::Failure(nothing) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": "http://127.0.0.1:4321/cb?code=n&state=anything"
            }),
        )
        .await
        .unwrap() else {
            panic!("an already signed in start must leave no attempt to complete");
        };
        assert_eq!(
            nothing["error"]["detail"],
            "Start the sign-in to linear again."
        );
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn settings_and_thread_callbacks_do_not_overwrite_each_other() {
        let (base, server_task) = spawn_provider_oauth_mock(MockProviderOAuthMode::Normal).await;
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&settings_for_linear(&base)).unwrap(),
        )
        .unwrap();

        let Reply::Success(settings_start) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.start",
            &json!({ "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected settings start Success");
        };
        let (settings_state, settings_redirect) =
            callback_from_auth_url(settings_start["authorizationUrl"].as_str().unwrap());
        let Reply::Success(thread_start) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("thread start must not overwrite the settings attempt");
        };
        let (thread_state, thread_redirect) =
            callback_from_auth_url(thread_start["authorizationUrl"].as_str().unwrap());
        assert_ne!(settings_state, thread_state);

        let Reply::Success(_) = dispatch_rpc(
            &state,
            "mcpGateway.signIn.complete",
            &json!({
                "server": "linear",
                "callbackUrl": format!("{settings_redirect}?code=s&state={settings_state}")
            }),
        )
        .await
        .unwrap() else {
            panic!("settings callback must complete after a thread start");
        };
        let Reply::Success(_) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": format!("{thread_redirect}?code=t&state={thread_state}")
            }),
        )
        .await
        .unwrap() else {
            panic!("thread callback must survive the settings completion");
        };

        server_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn project_grant_cleanup_and_project_aware_sign_out() {
        let (base, server_task) = spawn_provider_oauth_mock(MockProviderOAuthMode::Normal).await;
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;
        let url = format!("{base}/mcp");
        let entry = json!({
            "enabled": true,
            "transport": { "type": "http", "url": url, "headers": [] }
        });
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": true,
                "mcpServers": {},
                "projectSettingsOverrides": {
                    "proj-signin": { "mcpServers": { "linear": entry.clone() } },
                    "proj-other": { "mcpServers": { "linear": entry.clone() } }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        async fn sign_in_thread(state: &Arc<AppState>, pt_id: &str) -> Reply {
            let started = dispatch_rpc(
                state,
                "provider.mcpSignIn.start",
                &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
            )
            .await
            .unwrap();
            let Reply::Success(started) = started else {
                panic!("expected start Success, got {started:?}");
            };
            let (oauth_state, redirect) =
                callback_from_auth_url(started["authorizationUrl"].as_str().unwrap());
            dispatch_rpc(
                state,
                "provider.mcpSignIn.complete",
                &json!({
                    "threadId": "t-signin",
                    "providerThreadId": pt_id,
                    "server": "linear",
                    "callbackUrl": format!("{redirect}?code=project&state={oauth_state}")
                }),
            )
            .await
            .unwrap()
        }

        let transport = json!({ "type": "http", "url": format!("{base}/mcp"), "headers": [] });
        let Reply::Success(_) = sign_in_thread(&state, &pt_id).await else {
            panic!("expected project sign-in Success");
        };
        assert!(state.mcp_gateway.holds_token("linear", &transport));

        // One project still uses the same address and client: keep the grant.
        state
            .settings
            .update_mcp_server(Some("proj-signin"), "linear", None)
            .unwrap();
        assert!(state.mcp_gateway.holds_token("linear", &transport));

        // The last project using it is removed: the grant goes with it.
        state
            .settings
            .update_mcp_server(Some("proj-other"), "linear", None)
            .unwrap();
        assert!(!state.mcp_gateway.holds_token("linear", &transport));

        // Settings sign-out also resolves a project-only server by name.
        state
            .settings
            .update_mcp_server(Some("proj-signin"), "linear", Some(&entry))
            .unwrap();
        let Reply::Success(_) = sign_in_thread(&state, &pt_id).await else {
            panic!("expected second project sign-in Success");
        };
        assert!(state.mcp_gateway.holds_token("linear", &transport));
        let Reply::Success(_) =
            dispatch_rpc(&state, "mcpGateway.signOut", &json!({ "server": "linear" }))
                .await
                .unwrap()
        else {
            panic!("project-only server must sign out");
        };
        assert!(!state.mcp_gateway.holds_token("linear", &transport));

        server_task.abort();
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn provider_completion_preserves_shared_busy_session() {
        let (base, server_task) = spawn_provider_oauth_mock(MockProviderOAuthMode::Normal).await;
        let (_dir, state, pt_id) = setup_provider_sign_in_fixture(true, false).await;
        crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.create",
                "commandId": "cmd-create-other",
                "threadId": "t-other",
                "projectId": "proj-signin",
                "title": "Other Thread",
                "modelSelection": { "instanceId": "codex", "model": "gpt-5" },
                "runtimeMode": "full-access",
                "interactionMode": "default",
                "branch": null,
                "worktreePath": null,
                "createdBy": "user",
                "creationSource": "web"
            }),
        )
        .await
        .unwrap();
        let other_run_id = uuid::Uuid::new_v4();
        state
            .commit(crate::store::Event::RunStarted(crate::store::Run {
                id: other_run_id,
                thread_id: "t-other".into(),
                provider: "default".into(),
                status: "running".into(),
                started_at: 1,
                finished_at: None,
                error: None,
                user_message_id: None,
                queue_held: false,
                restart_cut: None,
                restart_continuation_of: None,
                requeued_at: None,
                background_work: vec![],
                continuation: None,
                resend_owed: false,
                resends: 0,
                wire_id: None,
                driver: Some(crate::workspace::provider::CODEX.into()),
                model_selection: None,
                output_schema: None,
                fresh_context: false,
                ordinal: None,
                cancelled_in_queue: false,
                steering_restarts: 0,
            }))
            .await
            .unwrap();
        state
            .commit(crate::store::Event::RunProvider {
                visible_text: None,
                run_id: other_run_id,
                thread_id: "t-other".into(),
                event: crate::workspace::ProviderEvent::ProviderThread {
                    driver: crate::workspace::provider::CODEX.into(),
                    native_thread_id: "native-other-1".into(),
                    resumed: false,
                    model: None,
                    opencode2: None,
                    native_title: None,
                    native_updated_at: None,
                    context_usage: None,
                    session_started: None,
                },
                position: None,
            })
            .await
            .unwrap();
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&settings_for_linear(&base)).unwrap(),
        )
        .unwrap();

        let Reply::Success(started) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.start",
            &json!({ "threadId": "t-signin", "providerThreadId": pt_id, "server": "linear" }),
        )
        .await
        .unwrap() else {
            panic!("expected start Success");
        };
        let (oauth_state, redirect) =
            callback_from_auth_url(started["authorizationUrl"].as_str().unwrap());
        let Reply::Success(_) = dispatch_rpc(
            &state,
            "provider.mcpSignIn.complete",
            &json!({
                "threadId": "t-signin",
                "providerThreadId": pt_id,
                "server": "linear",
                "callbackUrl": format!("{redirect}?code=shared&state={oauth_state}")
            }),
        )
        .await
        .unwrap() else {
            panic!("expected complete Success");
        };
        let store = state.store.read().await;
        assert!(
            store
                .threads
                .get("t-signin")
                .unwrap()
                .provider
                .session_live(),
            "a provider session shared with a busy thread must stay open"
        );
        assert!(store
            .threads
            .get("t-other")
            .unwrap()
            .provider
            .session_live());

        server_task.abort();
    }
}

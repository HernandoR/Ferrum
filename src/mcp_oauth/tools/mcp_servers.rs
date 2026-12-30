//! `t3_mcp_servers_read` and `t3_mcp_server_update`
//! (`apps/server/src/mcp/toolkits/environment/handlers.ts`).
use super::*;
use crate::mcp_gateway::validate_mcp_server_name;
use serde_json::{json, Map, Value};

fn invalid(message: impl Into<String>) -> Refusal {
    failure("invalid_request", message)
}

fn unavailable() -> Refusal {
    failure(
        "orchestration_error",
        "The operation could not be completed.",
    )
}

fn check_allowed_args(tool: &str, args: &Value, allowed: &[&str]) -> Result<(), Refusal> {
    let Some(obj) = args.as_object() else {
        return Ok(());
    };
    let unknown: Vec<String> = obj
        .keys()
        .filter(|k| !allowed.contains(&k.as_str()))
        .map(|k| Value::String(k.clone()).to_string())
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    Err(Refusal::Rpc(
        -32602,
        format!(
            "Invalid parameters for tool '{tool}': Unknown argument{} {}. Accepted arguments: {}.",
            if unknown.len() == 1 { "" } else { "s" },
            unknown.join(", "),
            allowed.join(", "),
        ),
    ))
}

fn trimmed_optional_id<'a>(args: &'a Value, key: &str) -> Result<Option<&'a str>, Refusal> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let trimmed = crate::settings::schema::trim(s);
            if trimmed.is_empty() {
                Err(invalid_arguments())
            } else {
                Ok(Some(trimmed))
            }
        }
        Some(_) => Err(invalid_arguments()),
    }
}

/// MCP servers as `t3_mcp_servers_read` shows them: a secret only as `{ stored }`.
fn mcp_servers_view(tools: &Value, project: Option<&str>) -> Value {
    let servers = match project {
        Some(id) => &tools["projectSettingsOverrides"][id]["mcpServers"],
        None => &tools["mcpServers"],
    };
    let values = |variables: &Value| -> Value {
        let mut out = Map::new();
        for var in variables.as_array().into_iter().flatten() {
            let Some(name) = var["name"].as_str() else {
                continue;
            };
            let entry = if var["sensitive"] == true {
                let has_value = !var["value"].as_str().unwrap_or_default().is_empty();
                json!({ "stored": has_value })
            } else {
                json!(var["value"].as_str().unwrap_or_default())
            };
            out.insert(name.to_owned(), entry);
        }
        Value::Object(out)
    };
    let mut out = Map::new();
    for (name, entry) in servers.as_object().into_iter().flatten() {
        let enabled = entry["enabled"].as_bool().unwrap_or(true);
        let mut row = match entry.get("transport").filter(|v| v.is_object()) {
            None => json!({ "enabled": enabled }),
            Some(transport) if transport["type"] == "stdio" => json!({
                "enabled": enabled,
                "command": transport["command"],
                "args": transport["args"].as_array().cloned().unwrap_or_default(),
                "env": values(&transport["env"]),
            }),
            Some(transport) => {
                let mut obj = Map::new();
                obj.insert("enabled".into(), json!(enabled));
                obj.insert("url".into(), transport["url"].clone());
                obj.insert("headers".into(), values(&transport["headers"]));
                if let Some(oauth) = transport.get("oauth").filter(|v| v.is_object()) {
                    let mut oauth_view = Map::new();
                    oauth_view.insert("clientId".into(), oauth["clientId"].clone());
                    if let Some(cs) = oauth.get("clientSecret").filter(|v| v.is_object()) {
                        let secret_view = if cs["sensitive"] == true {
                            let has_value = !cs["value"].as_str().unwrap_or_default().is_empty();
                            json!({ "stored": has_value })
                        } else {
                            json!(cs["value"].as_str().unwrap_or_default())
                        };
                        oauth_view.insert("clientSecret".into(), secret_view);
                    }
                    obj.insert("oauth".into(), Value::Object(oauth_view));
                }
                Value::Object(obj)
            }
        };
        if entry["transport"]["type"] == "stdio"
            && crate::mcp_gateway::mcp_server_starts_eagerly(tools, project, name)
        {
            row["eager"] = json!(true);
        }
        out.insert(name.clone(), row);
    }
    json!({ "servers": out })
}

async fn require_project<S: McpHost>(host: &S, project_id: &str) -> Result<(), Refusal> {
    let store = host.control_state().store.read().await;
    let exists = store
        .project_rows
        .get(project_id)
        .is_some_and(|row| row["deletedAt"].is_null());
    if !exists {
        return Err(invalid("The project was not found."));
    }
    Ok(())
}

enum WriteValue {
    Plain(String),
    Stored,
    SecretRef {
        secret_ref: String,
        prefix: Option<String>,
    },
}

fn parse_write_value(value: &Value) -> Result<WriteValue, Refusal> {
    if let Some(s) = value.as_str() {
        return Ok(WriteValue::Plain(s.to_owned()));
    }
    let Some(obj) = value.as_object() else {
        return Err(invalid_arguments());
    };
    if obj.get("stored") == Some(&Value::Bool(true)) && obj.len() == 1 {
        return Ok(WriteValue::Stored);
    }
    if let Some(sr) = obj.get("secretRef").and_then(Value::as_str) {
        let trimmed = crate::settings::schema::trim(sr);
        if trimmed.is_empty() {
            return Err(invalid_arguments());
        }
        let prefix = match obj.get("prefix") {
            None => None,
            Some(Value::String(p)) => Some(p.clone()),
            Some(_) => return Err(invalid_arguments()),
        };
        if obj
            .keys()
            .any(|k| !matches!(k.as_str(), "secretRef" | "prefix"))
        {
            return Err(invalid_arguments());
        }
        return Ok(WriteValue::SecretRef {
            secret_ref: trimmed.to_owned(),
            prefix,
        });
    }
    Err(invalid_arguments())
}

fn parse_write_map(value: &Value) -> Result<Vec<(String, WriteValue)>, Refusal> {
    let Some(obj) = value.as_object() else {
        return Err(invalid_arguments());
    };
    let mut entries = Vec::with_capacity(obj.len());
    for (k, v) in obj {
        let name = crate::settings::schema::trim(k);
        if name.is_empty() {
            return Err(invalid_arguments());
        }
        entries.push((name.to_owned(), parse_write_value(v)?));
    }
    Ok(entries)
}

fn parse_server_input<S: McpHost>(
    host: &S,
    server: &Value,
    existing: Option<&Value>,
    caller_project_id: Option<&str>,
) -> Result<Value, Refusal> {
    let Some(obj) = server.as_object() else {
        return Err(invalid_arguments());
    };
    for key in obj.keys() {
        if !matches!(
            key.as_str(),
            "enabled" | "command" | "args" | "eager" | "env" | "url" | "headers" | "oauth"
        ) {
            return Err(invalid_arguments());
        }
    }
    let enabled = match obj.get("enabled") {
        None => true,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid_arguments()),
    };
    let command = match obj.get("command") {
        None => None,
        Some(Value::String(s)) => {
            let t = crate::settings::schema::trim(s);
            if t.is_empty() {
                return Err(invalid_arguments());
            }
            Some(t.to_owned())
        }
        Some(_) => return Err(invalid_arguments()),
    };
    let url = match obj.get("url") {
        None => None,
        Some(Value::String(s)) => {
            let t = crate::settings::schema::trim(s);
            if t.is_empty() {
                return Err(invalid_arguments());
            }
            Some(t.to_owned())
        }
        Some(_) => return Err(invalid_arguments()),
    };
    if command.is_none() == url.is_none() {
        return Err(invalid("Give either `command` or `url`."));
    }
    if command.is_some() && obj.contains_key("headers") {
        return Err(invalid("`headers` go with `url`."));
    }
    if obj.get("eager").is_some_and(|v| !v.is_boolean()) {
        return Err(invalid_arguments());
    }
    if url.is_some()
        && (obj.contains_key("args") || obj.contains_key("env") || obj.contains_key("eager"))
    {
        return Err(invalid("`args`, `env` and `eager` go with `command`."));
    }
    if command.is_some() && obj.contains_key("oauth") {
        return Err(invalid("`oauth` goes with `url`."));
    }
    let args: Vec<Value> = match obj.get("args") {
        None => Vec::new(),
        Some(Value::Array(arr)) => {
            if !arr.iter().all(Value::is_string) {
                return Err(invalid_arguments());
            }
            arr.clone()
        }
        Some(_) => return Err(invalid_arguments()),
    };
    let entries = if command.is_some() {
        match obj.get("env") {
            None => Vec::new(),
            Some(v) => parse_write_map(v)?,
        }
    } else {
        match obj.get("headers") {
            None => Vec::new(),
            Some(v) => parse_write_map(v)?,
        }
    };
    let oauth_input = match obj.get("oauth") {
        None => None,
        Some(Value::Object(o)) => {
            for k in o.keys() {
                if !matches!(k.as_str(), "clientId" | "clientSecret") {
                    return Err(invalid_arguments());
                }
            }
            let client_id = o
                .get("clientId")
                .and_then(Value::as_str)
                .map(crate::settings::schema::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(invalid_arguments)?
                .to_owned();
            let client_secret = match o.get("clientSecret") {
                None => None,
                Some(v) => Some(parse_write_value(v)?),
            };
            Some((client_id, client_secret))
        }
        Some(_) => return Err(invalid_arguments()),
    };

    // Keys are stored per transport (env or header), so one survives only on the same transport.
    let existing_transport = existing
        .and_then(|e| e.get("transport"))
        .filter(|v| v.is_object());
    let same_transport = existing_transport
        .is_some_and(|t| (command.is_some()) == (t["type"].as_str() == Some("stdio")));
    let stored_names: std::collections::HashSet<String> = if same_transport {
        let t = existing_transport.unwrap();
        let list = if t["type"] == "stdio" {
            &t["env"]
        } else {
            &t["headers"]
        };
        list.as_array()
            .into_iter()
            .flatten()
            .filter(|v| {
                v["sensitive"] == true && !v["value"].as_str().unwrap_or_default().is_empty()
            })
            .filter_map(|v| v["name"].as_str().map(str::to_owned))
            .collect()
    } else {
        std::collections::HashSet::new()
    };

    // Validate ALL stored & secretRef entries BEFORE consuming any secretRef.
    for (name, val) in &entries {
        match val {
            WriteValue::Plain(_) => {}
            WriteValue::Stored if !stored_names.contains(name) => {
                return Err(invalid(format!("No secret is stored for {name}.")));
            }
            WriteValue::Stored => {}
            WriteValue::SecretRef { .. } if caller_project_id.is_none() => {
                return Err(invalid(
                    "A `secretRef` can only be used from the thread that asked for it.",
                ));
            }
            WriteValue::SecretRef { .. } => {}
        }
    }
    let stored_oauth_secret = existing_transport.is_some_and(|t| {
        t["type"] == "http"
            && t["oauth"]["clientSecret"]["sensitive"] == true
            && !t["oauth"]["clientSecret"]["value"]
                .as_str()
                .unwrap_or_default()
                .is_empty()
    });
    if let Some((_, Some(secret_val))) = &oauth_input {
        match secret_val {
            WriteValue::Plain(_) => {}
            WriteValue::Stored if !stored_oauth_secret => {
                return Err(invalid("No OAuth client secret is stored for this server."));
            }
            WriteValue::Stored => {}
            WriteValue::SecretRef { .. } if caller_project_id.is_none() => {
                return Err(invalid(
                    "A `secretRef` can only be used from the thread that asked for it.",
                ));
            }
            WriteValue::SecretRef { .. } => {}
        }
    }

    let consume_ref = |secret_ref: &str, prefix: Option<&str>| -> Result<String, Refusal> {
        let project_id = caller_project_id.ok_or_else(|| {
            invalid("A `secretRef` can only be used from the thread that asked for it.")
        })?;
        let secrets_dir = host
            .secrets_dir()
            .ok_or_else(|| invalid("Could not read the secret."))?;
        let secret = crate::secret_requests::Store::new(secrets_dir)
            .consume(secret_ref, project_id)
            .map_err(|e| invalid(e.message()))?;
        Ok(format!("{}{secret}", prefix.unwrap_or_default()))
    };

    let mut variables = Vec::with_capacity(entries.len());
    for (name, val) in entries {
        let entry = match val {
            WriteValue::Plain(value) => json!({ "name": name, "value": value, "sensitive": false }),
            WriteValue::Stored => {
                json!({ "name": name, "value": "", "sensitive": true, "valueRedacted": true })
            }
            WriteValue::SecretRef { secret_ref, prefix } => {
                let value = consume_ref(&secret_ref, prefix.as_deref())?;
                json!({ "name": name, "value": value, "sensitive": true })
            }
        };
        variables.push(entry);
    }

    let transport = if let Some(cmd) = command {
        json!({
            "type": "stdio",
            "command": cmd,
            "args": args,
            "env": variables,
        })
    } else {
        let mut t = json!({
            "type": "http",
            "url": url.unwrap(),
            "headers": variables,
        });
        if let Some((client_id, client_secret)) = oauth_input {
            let mut oauth_obj = Map::new();
            oauth_obj.insert("clientId".into(), json!(client_id));
            if let Some(cs) = client_secret {
                let cs_val = match cs {
                    WriteValue::Plain(value) => json!({ "value": value, "sensitive": false }),
                    WriteValue::Stored => {
                        json!({ "value": "", "sensitive": true, "valueRedacted": true })
                    }
                    WriteValue::SecretRef { secret_ref, prefix } => {
                        let value = consume_ref(&secret_ref, prefix.as_deref())?;
                        json!({ "value": value, "sensitive": true })
                    }
                };
                oauth_obj.insert("clientSecret".into(), cs_val);
            }
            t["oauth"] = Value::Object(oauth_obj);
        }
        t
    };

    let mut config = json!({
        "enabled": enabled,
        "transport": transport,
    });
    if let Some(eager) = obj.get("eager") {
        config["eager"] = eager.clone();
    }
    Ok(config)
}

fn parse_project_server_entry<S: McpHost>(
    host: &S,
    server: &Value,
    existing: Option<&Value>,
    inherited: Option<&Value>,
    caller_project_id: Option<&str>,
) -> Result<Value, Refusal> {
    let Some(obj) = server.as_object() else {
        return Err(invalid_arguments());
    };
    if obj.contains_key("command") || obj.contains_key("url") {
        return parse_server_input(host, server, existing, caller_project_id);
    }
    if obj.contains_key("args")
        || obj.contains_key("eager")
        || obj.contains_key("env")
        || obj.contains_key("headers")
        || obj.contains_key("oauth")
    {
        return Err(invalid(
            "Give `command` or `url`, or only `enabled` to switch the environment's.",
        ));
    }
    if obj.keys().any(|k| k != "enabled") {
        return Err(invalid_arguments());
    }
    if inherited.is_none() {
        return Err(invalid(
            "The environment has no server by that name to switch.",
        ));
    }
    let enabled = match obj.get("enabled") {
        None => true,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid_arguments()),
    };
    Ok(json!({ "enabled": enabled }))
}

/// `t3_mcp_servers_read`: list the MCP servers this environment gives agents,
/// or with `projectId` that project's own entries.
pub(super) async fn read<S: McpHost>(host: &Arc<S>, args: &Value) -> Outcome {
    check_allowed_args("t3_mcp_servers_read", args, &["environmentId", "projectId"])?;
    let project_id = trimmed_optional_id(args, "projectId")?;
    let current = host.mcp_tools_settings().map_err(|_| unavailable())?;
    if let Some(project_id) = project_id {
        require_project(&**host, project_id).await?;
    }
    Ok(mcp_servers_view(&current, project_id))
}

/// `t3_mcp_server_update`: add, replace or remove (`server: null`) an MCP server.
pub(super) async fn update<S: McpHost>(host: &Arc<S>, caller: &Caller, args: &Value) -> Outcome {
    check_allowed_args(
        "t3_mcp_server_update",
        args,
        &["environmentId", "projectId", "name", "server"],
    )?;
    let project_id = trimmed_optional_id(args, "projectId")?.map(str::to_owned);
    let raw_name = args.get("name").and_then(Value::as_str).ok_or_else(|| {
        Refusal::Rpc(
            -32602,
            "Invalid parameters for tool 't3_mcp_server_update': Missing key\n  at [\"name\"]"
                .into(),
        )
    })?;
    let name = validate_mcp_server_name(raw_name).map_err(|issue| {
        Refusal::Rpc(
            -32602,
            format!("Invalid parameters for tool 't3_mcp_server_update': {issue}\n  at [\"name\"]"),
        )
    })?;
    let Some(server) = args.get("server") else {
        return Err(Refusal::Rpc(
            -32602,
            "Invalid parameters for tool 't3_mcp_server_update': Missing key\n  at [\"server\"]"
                .into(),
        ));
    };

    projects::environment_writer(&**host, caller, Some(projects::NOT_LINKED_WHAT)).await?;
    host.check_mcp_server_writable(project_id.as_deref(), &name)
        .map_err(|(code, msg)| failure(code, msg))?;
    let current = host.mcp_tools_settings().map_err(|_| unavailable())?;
    if server.get("eager").is_some() && current["eagerMcpServersLocked"] == true {
        return Err(invalid(
            "A policy sets which servers start with every session.",
        ));
    }
    let caller_project_id = caller.thread.as_ref().map(|t| t.project_id.as_str());
    let thread_id = caller.thread.as_ref().map(|t| t.id.clone());

    if let Some(pid) = project_id {
        require_project(&**host, &pid).await?;
        let entry = if server.is_null() {
            None
        } else {
            let existing = current["projectSettingsOverrides"]
                .get(&pid)
                .and_then(|p| p.get("mcpServers"))
                .and_then(|m| m.get(&name));
            let inherited = current["mcpServers"].get(&name);
            Some(parse_project_server_entry(
                &**host,
                server,
                existing,
                inherited,
                caller_project_id,
            )?)
        };
        let saved = host
            .save_mcp_server(thread_id, Some(pid.clone()), name, entry)
            .await
            .map_err(|(code, msg)| failure(code, msg))?;
        return Ok(mcp_servers_view(&saved, Some(&pid)));
    }

    let config = if server.is_null() {
        None
    } else {
        Some(parse_server_input(
            &**host,
            server,
            current["mcpServers"].get(&name),
            caller_project_id,
        )?)
    };
    let saved = host
        .save_mcp_server(thread_id, None, name, config)
        .await
        .map_err(|(code, msg)| failure(code, msg))?;
    Ok(mcp_servers_view(&saved, None))
}

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::*;
    use crate::{AppState, Event, Project};

    fn full_access_client() -> Caller {
        Caller {
            granted: crate::mcp_oauth::McpAccess {
                access: "full-access".into(),
                peer_link: false,
                session_id: "sess-1".into(),
                label: "client".into(),
                thread: None,
                link_expires_ms: None,
            },
            runtime_limit: None,
            plan_only: false,
            thread: None,
            origin: None,
            question_cursor: None,
            tool_exposure: super::ToolExposureMode::Full,
        }
    }

    fn read_only_client() -> Caller {
        Caller {
            granted: crate::mcp_oauth::McpAccess {
                access: "read-only".into(),
                peer_link: false,
                session_id: "sess-ro".into(),
                label: "ro".into(),
                thread: None,
                link_expires_ms: None,
            },
            runtime_limit: None,
            plan_only: false,
            thread: None,
            origin: None,
            question_cursor: None,
            tool_exposure: super::ToolExposureMode::Full,
        }
    }

    async fn thread_caller_with_live_run(
        state: &Arc<AppState>,
        project_id: &str,
        thread_id: &str,
    ) -> Caller {
        state
            .commit(Event::ProjectCreated(Project {
                id: project_id.into(),
                name: "Proj".into(),
                path: "/tmp/proj".into(),
                created_at: crate::now(),
            }))
            .await
            .unwrap();
        let create = json!({
            "type": "thread.create",
            "commandId": format!("cmd:create:{thread_id}"),
            "threadId": thread_id,
            "projectId": project_id,
            "title": "Test",
            "modelSelection": { "instanceId": "codex", "model": "gpt-5" },
            "runtimeMode": "full-access",
            "interactionMode": "default",
            "branch": null,
            "worktreePath": null,
            "createdBy": "user",
            "creationSource": "web",
        });
        crate::dispatch_orchestration_command(state.clone(), create)
            .await
            .unwrap();
        // Record a running run so `writing_caller` sees an active run.
        let run = crate::Run {
            id: uuid::Uuid::new_v4(),
            thread_id: thread_id.into(),
            provider: "codex".into(),
            status: "running".into(),
            started_at: crate::now(),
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
            driver: Some("codex".into()),
            model_selection: None,
            output_schema: None,
            fresh_context: false,
            ordinal: Some(1),
            cancelled_in_queue: false,
            steering_restarts: 0,
        };
        state.commit(Event::RunStarted(run)).await.unwrap();
        Caller {
            granted: crate::mcp_oauth::McpAccess {
                access: "full-access".into(),
                peer_link: false,
                session_id: "sess-thread".into(),
                label: "thread".into(),
                thread: Some(crate::mcp_oauth::ThreadScope {
                    thread_id: thread_id.into(),
                    provider_session_id: "provider:1".into(),
                    provider_instance_id: "codex".into(),
                }),
                link_expires_ms: None,
            },
            runtime_limit: None,
            plan_only: false,
            thread: Some(ThreadCaller {
                id: thread_id.into(),
                title: "Test".into(),
                project_id: project_id.into(),
                runtime_mode: "full-access".into(),
                interaction_mode: "default".into(),
                provider_instance_id: "codex".into(),
                model: "gpt-5".into(),
                model_options: json!([]),
            }),
            origin: None,
            question_cursor: None,
            tool_exposure: super::ToolExposureMode::Full,
        }
    }

    #[tokio::test]
    async fn eager_command_preference_round_trips_and_projects_can_opt_out() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        state.disable_provider_status_checks();
        let caller = thread_caller_with_live_run(&state, "proj-1", "thread-1").await;
        let args = json!({"name":"watcher","server":{"command":"watch","eager":true}});
        let saved = call(&state, &caller, "t3_mcp_server_update", &args)
            .await
            .unwrap_or_else(|_| panic!("update failed"));
        assert_eq!(saved["servers"]["watcher"]["eager"], true);
        let project =
            json!({"projectId":"proj-1","name":"watcher","server":{"command":"own","eager":false}});
        let own = call(&state, &caller, "t3_mcp_server_update", &project)
            .await
            .unwrap_or_else(|_| panic!("project update failed"));
        assert_eq!(own["servers"]["watcher"]["command"], "own");
        assert!(own["servers"]["watcher"].get("eager").is_none());
        let current = call(&state, &caller, "t3_mcp_servers_read", &json!({}))
            .await
            .unwrap_or_else(|_| panic!("read failed"));
        assert_eq!(current, saved);
        let raw = state.settings.mcp_tools_settings().unwrap();
        assert_eq!(raw["eagerMcpServers"], json!(["watcher"]));
        assert!(raw["mcpServers"]["watcher"].get("eager").is_none());
        assert_eq!(
            raw["projectSettingsOverrides"]["proj-1"]["mcpServers"]["watcher"]["eager"],
            false
        );
        let invalid =
            json!({"name":"watcher","server":{"url":"https://example.test/mcp","eager":true}});
        assert!(call(&state, &caller, "t3_mcp_server_update", &invalid)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn mcp_server_update_saves_secret_ref_and_never_echoes_secret() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        state.disable_provider_status_checks();
        let caller = thread_caller_with_live_run(&state, "proj-1", "thread-1").await;

        let store = crate::secret_requests::Store::new(state.paths.secrets.clone());
        store
            .save("thread-1", "item-1", "proj-1", "lin-secret")
            .unwrap();
        let ref1 = store.saved_ref("thread-1", "item-1").unwrap();
        store
            .save("thread-1", "item-2", "proj-1", "client-secret")
            .unwrap();
        let ref2 = store.saved_ref("thread-1", "item-2").unwrap();

        let res = call(
            &state,
            &caller,
            "t3_mcp_server_update",
            &json!({
                "name": "linear",
                "server": {
                    "url": "https://mcp.linear.app/mcp",
                    "headers": {
                        "Authorization": { "secretRef": ref1, "prefix": "Bearer " },
                        "X-Team": "${LINEAR_TEAM}"
                    },
                    "oauth": {
                        "clientId": "lin-client",
                        "clientSecret": { "secretRef": ref2 }
                    }
                }
            }),
        )
        .await
        .unwrap_or_else(|_| panic!("update failed"));
        assert_eq!(
            res,
            json!({
                "servers": {
                    "linear": {
                        "enabled": true,
                        "url": "https://mcp.linear.app/mcp",
                        "headers": {
                            "Authorization": { "stored": true },
                            "X-Team": "${LINEAR_TEAM}"
                        },
                        "oauth": {
                            "clientId": "lin-client",
                            "clientSecret": { "stored": true }
                        }
                    }
                }
            })
        );

        // Materialized settings hold the actual secrets while settings.json on disk is redacted.
        let materialized = state.settings.mcp_tools_settings().unwrap();
        assert_eq!(
            materialized["mcpServers"]["linear"]["transport"]["headers"][0]["value"],
            "Bearer lin-secret"
        );
        assert_eq!(
            materialized["mcpServers"]["linear"]["transport"]["oauth"]["clientSecret"]["value"],
            "client-secret"
        );
        let raw_disk = std::fs::read_to_string(&state.paths.settings).unwrap();
        assert!(!raw_disk.contains("lin-secret"));
        assert!(!raw_disk.contains("client-secret"));

        // Keeping stored secret on same transport works.
        let kept = call(
            &state,
            &caller,
            "t3_mcp_server_update",
            &json!({
                "name": "linear",
                "server": {
                    "url": "https://mcp.linear.app/mcp",
                    "headers": {
                        "Authorization": { "stored": true }
                    },
                    "oauth": {
                        "clientId": "lin-client",
                        "clientSecret": { "stored": true }
                    }
                }
            }),
        )
        .await
        .unwrap_or_else(|_| panic!("keep stored failed"));
        assert_eq!(
            kept["servers"]["linear"]["headers"]["Authorization"],
            json!({ "stored": true })
        );

        // Refuses to keep a secret across a transport change (http -> stdio).
        let err = call(
            &state,
            &caller,
            "t3_mcp_server_update",
            &json!({
                "name": "linear",
                "server": {
                    "command": "linear-mcp",
                    "env": { "Authorization": { "stored": true } }
                }
            }),
        )
        .await;
        assert!(matches!(err, Err(Refusal::Failure("invalid_request", _))));

        // t3_mcp_servers_read returns the same redacted view.
        let read_res = call(
            &state,
            &read_only_client(),
            "t3_mcp_servers_read",
            &json!({}),
        )
        .await
        .unwrap_or_else(|_| panic!("read failed"));
        assert_eq!(
            read_res["servers"]["linear"]["headers"]["Authorization"],
            json!({ "stored": true })
        );

        // Read-only client cannot update.
        let denied = call(
            &state,
            &read_only_client(),
            "t3_mcp_server_update",
            &json!({ "name": "linear", "server": null }),
        )
        .await;
        assert!(matches!(
            denied,
            Err(Refusal::Failure("capability_denied", _))
        ));
    }

    #[tokio::test]
    async fn mcp_server_update_project_override_and_removal() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        state.disable_provider_status_checks();
        state
            .commit(Event::ProjectCreated(Project {
                id: "proj-1".into(),
                name: "One".into(),
                path: "/tmp/one".into(),
                created_at: crate::now(),
            }))
            .await
            .unwrap();
        let client = full_access_client();

        // Add environment server `docs`.
        call(
            &state,
            &client,
            "t3_mcp_server_update",
            &json!({ "name": "docs", "server": { "command": "docs-mcp", "args": ["--stdio"] } }),
        )
        .await
        .unwrap_or_else(|_| panic!("add docs failed"));

        // Switch `docs` off for proj-1.
        let switched = call(
            &state,
            &client,
            "t3_mcp_server_update",
            &json!({ "projectId": "proj-1", "name": "docs", "server": { "enabled": false } }),
        )
        .await
        .unwrap_or_else(|_| panic!("project switch failed"));
        assert_eq!(
            switched,
            json!({ "servers": { "docs": { "enabled": false } } })
        );

        // Switching a server the environment doesn't define is refused.
        let missing = call(
            &state,
            &client,
            "t3_mcp_server_update",
            &json!({ "projectId": "proj-1", "name": "nope", "server": { "enabled": false } }),
        )
        .await;
        assert!(matches!(
            missing,
            Err(Refusal::Failure("invalid_request", _))
        ));

        // Reading unknown project fails.
        let bad_proj = call(
            &state,
            &client,
            "t3_mcp_servers_read",
            &json!({ "projectId": "missing" }),
        )
        .await;
        assert!(matches!(
            bad_proj,
            Err(Refusal::Failure("invalid_request", _))
        ));

        // Unknown key on a project `{ enabled }` switch object is rejected.
        let extra_key = call(
            &state,
            &client,
            "t3_mcp_server_update",
            &json!({
                "projectId": "proj-1",
                "name": "docs",
                "server": { "enabled": false, "bogus": 1 }
            }),
        )
        .await;
        assert!(matches!(extra_key, Err(Refusal::Rpc(-32602, _))));

        // Blank/whitespace `secretRef` is rejected as invalid arguments.
        let blank_ref = call(
            &state,
            &client,
            "t3_mcp_server_update",
            &json!({
                "name": "docs",
                "server": {
                    "command": "docs-mcp",
                    "env": { "TOKEN": { "secretRef": "   " } }
                }
            }),
        )
        .await;
        assert!(matches!(blank_ref, Err(Refusal::Rpc(-32602, _))));

        // Removing the project override leaves project servers empty.
        let removed = call(
            &state,
            &client,
            "t3_mcp_server_update",
            &json!({ "projectId": "proj-1", "name": "docs", "server": null }),
        )
        .await
        .unwrap_or_else(|_| panic!("remove project override failed"));
        assert_eq!(removed, json!({ "servers": {} }));

        // Removing the environment server removes it.
        let removed_env = call(
            &state,
            &client,
            "t3_mcp_server_update",
            &json!({ "name": "docs", "server": null }),
        )
        .await
        .unwrap_or_else(|_| panic!("remove env server failed"));
        assert_eq!(removed_env, json!({ "servers": {} }));
    }

    #[tokio::test]
    async fn policy_locked_mcp_server_update_does_not_consume_secret_ref() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), vec![]).await.unwrap();
        state.disable_provider_status_checks();
        let caller = thread_caller_with_live_run(&state, "proj-lock", "t-lock").await;
        let locked = Arc::new(LockedHost {
            inner: state.clone(),
        });

        let store = crate::secret_requests::Store::new(state.paths.secrets.clone());
        store
            .save("t-lock", "item-1", "proj-lock", "s3cr3t")
            .unwrap();
        let secret_ref = store.saved_ref("t-lock", "item-1").unwrap();

        let result = call(
            &locked,
            &caller,
            "t3_mcp_server_update",
            &json!({
                "name": "linear",
                "server": {
                    "command": "linear-mcp",
                    "env": { "TOKEN": { "secretRef": secret_ref } }
                }
            }),
        )
        .await;
        assert!(matches!(
            result,
            Err(Refusal::Failure("capability_denied", _))
        ));
        // The one-time `secretRef` must NOT have been consumed by the refused update.
        let still_there = store.consume(&secret_ref, "proj-lock").unwrap();
        assert_eq!(still_there, "s3cr3t");
    }

    struct LockedHost {
        inner: Arc<AppState>,
    }
    impl crate::access_http::AuthHost for LockedHost {
        fn auth(&self) -> &crate::auth_service::AuthService {
            self.inner.auth()
        }
    }
    impl McpHost for LockedHost {
        fn oauth(&self) -> &crate::mcp_oauth::OAuth {
            self.inner.oauth()
        }
        fn environment_id(&self) -> &str {
            self.inner.environment_id()
        }
        fn linked_environments_enabled(&self) -> bool {
            self.inner.linked_environments_enabled()
        }
        fn linked_environments_denial(&self) -> Option<String> {
            self.inner.linked_environments_denial()
        }
        fn thread_groups_enabled(&self) -> bool {
            self.inner.thread_groups_enabled()
        }
        fn control_state(&self) -> &crate::control_state::ControlState {
            self.inner.control_state()
        }
        fn descriptor(&self) -> Value {
            self.inner.descriptor()
        }
        fn settings(&self) -> Value {
            self.inner.settings()
        }
        fn providers(&self) -> Value {
            self.inner.providers()
        }
        fn dispatch(
            self: &Arc<Self>,
            command: Value,
        ) -> crate::mcp_oauth::HostFuture<Result<u64, Value>> {
            self.inner.dispatch(command)
        }
        fn cancel_delegated_task(
            self: &Arc<Self>,
            parent_thread_id: String,
            task_id: String,
            stop: Value,
        ) -> crate::mcp_oauth::HostFuture<Result<(), Value>> {
            self.inner
                .cancel_delegated_task(parent_thread_id, task_id, stop)
        }
        fn mutate_project(
            self: &Arc<Self>,
            command: Value,
        ) -> crate::mcp_oauth::HostFuture<Result<Value, Value>> {
            self.inner.mutate_project(command)
        }
        fn create_named_project(
            self: &Arc<Self>,
            name: String,
        ) -> crate::mcp_oauth::HostFuture<Result<Value, Value>> {
            self.inner.create_named_project(name)
        }
        fn sleep(&self, duration: std::time::Duration) -> crate::runtime::Wait {
            self.inner.sleep(duration)
        }
        fn spawn(&self, task: crate::runtime::Task) {
            self.inner.spawn(task)
        }
        fn secrets_dir(&self) -> Option<std::path::PathBuf> {
            self.inner.secrets_dir()
        }
        fn mcp_tools_settings(&self) -> anyhow::Result<Value> {
            self.inner.mcp_tools_settings()
        }
        fn check_mcp_server_writable(
            &self,
            _project_id: Option<&str>,
            _name: &str,
        ) -> Result<(), (&'static str, String)> {
            Err((
                "capability_denied",
                "Setting \"mcpServers.linear\" is locked by managed policy.".to_owned(),
            ))
        }
    }
}

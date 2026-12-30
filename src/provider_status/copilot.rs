//! Copilot startup probes use the same native RPC version as a turn. Run
//! outside any checkout, so opening Settings never loads project extensions.
use super::{
    cli_binary, models_from_settings, now_iso, probe_env, probe_timeout, Draft, FolderScan,
    ProcessEnv, WorkspaceModels,
};
use crate::local_services::provider_turns::copilot::{agents, Client, Failure, TOKEN_NAMES};
use crate::workspace::TurnSpec;
use serde_json::{json, Value};
use std::path::Path;

fn token_name(key: &str) -> bool {
    TOKEN_NAMES
        .iter()
        .any(|name| name.eq_ignore_ascii_case(key))
}

pub(crate) fn environment(instance: &[(String, String)]) -> ProcessEnv {
    let mut env = super::base_env(&[]);
    env.retain(|key, _| !token_name(key));
    env.extend(instance.iter().cloned());
    env
}

pub(crate) fn has_token(env: &ProcessEnv) -> bool {
    env.iter()
        .any(|(key, value)| token_name(key) && !value.trim().is_empty())
}

pub(crate) async fn open(
    config: &Value,
    env: &ProcessEnv,
    state: &Path,
) -> Result<Client, Failure> {
    let dir = state.join("copilot-status-probe");
    tokio::fs::create_dir_all(&dir).await?;
    let spec = TurnSpec {
        cwd: dir.to_string_lossy().into_owned(),
        env: probe_env(env).into_iter().collect(),
        ..TurnSpec::default()
    };
    Client::start(&spec, &cli_binary(config, "copilot")).await
}

fn models(config: &Value, listed: &Value) -> Vec<Value> {
    let default = json!({"optionDescriptors":[]});
    let mut all = vec![
        json!({"slug":"auto","name":"Auto","isCustom":false,"isDefault":true,"capabilities":default}),
    ];
    for model in listed["models"].as_array().into_iter().flatten() {
        let Some(id) = model["id"]
            .as_str()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        else {
            continue;
        };
        if all.iter().any(|entry| entry["slug"] == id) || model["policy"]["state"] == "disabled" {
            continue;
        }
        let mut capabilities = default.clone();
        if let Some(tokens) = model["capabilities"]["limits"]["max_context_window_tokens"]
            .as_u64()
            .filter(|n| *n > 0)
        {
            capabilities["contextWindow"] = json!(tokens);
        }
        let name = model["name"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(id);
        all.push(json!({"slug":id,"name":name,"isCustom":false,"capabilities":capabilities}));
    }
    models_from_settings(all, &config["customModels"], default)
}

// Explicit projection: the CLI can also return private file paths, hooks,
// instructions, MCP environment variables and tool configuration.
fn with_agents(models: &mut [Value], agents: &[agents::Agent]) {
    let mut choices = vec![json!({"id":"default","label":"Default","isDefault":true})];
    for agent in agents {
        let mut entry = json!({"id":agent.id,"label":agent.label});
        if !agent.description.is_empty() {
            entry["description"] = json!(agent.description);
        }
        choices.push(entry);
    }
    for model in models {
        let descriptors = &mut model["capabilities"]["optionDescriptors"];
        if !descriptors.is_array() {
            *descriptors = json!([]);
        }
        let descriptors = descriptors.as_array_mut().unwrap();
        descriptors.retain(|row| row["id"] != "agent");
        if !agents.is_empty() {
            descriptors
                .push(json!({"id":"agent","label":"Agent","type":"select","options":choices}));
        }
    }
}

async fn skills(client: &mut Client, cwd: Option<&str>) -> Option<Vec<Value>> {
    let found = client
        .call("skills.discover", json!({"projectPaths":cwd.as_slice()}))
        .await
        .ok()?;
    let project = |skill: &Value| {
        let path = skill["path"].as_str().filter(|p| !p.is_empty())?;
        let name = skill["commandName"]
            .as_str()
            .or_else(|| skill["name"].as_str())?;
        let enabled = skill["enabled"].as_bool()?;
        let scope = skill["source"].as_str()?;
        let mut item = json!({"name":name,"path":path,"enabled":enabled,"scope":scope});
        if let Some(description) = skill["description"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            item["description"] = json!(description);
        }
        if skill["userInvocable"] != true {
            item["userInvocable"] = json!(false);
        }
        Some(item)
    };
    Some(
        found["skills"]
            .as_array()?
            .iter()
            .filter_map(project)
            .collect(),
    )
}

pub(super) async fn folder_scan(
    config: &Value,
    env: &ProcessEnv,
    state: &Path,
    cwd: &str,
    row: &Value,
) -> Option<FolderScan> {
    let scan = async {
        // Keep the executable in the neutral probe directory. The checkout
        // is supplied as data to discovery, never as the process cwd.
        let mut client = open(config, env, state).await.ok()?;
        let skills = skills(&mut client, Some(cwd)).await?;
        let models = match agents::discover(&mut client, Some(cwd)).await {
            Ok(agents) => {
                let mut models = row["models"].as_array().cloned().unwrap_or_default();
                with_agents(&mut models, &agents);
                if row["models"].as_array() == Some(&models) {
                    WorkspaceModels::Same
                } else {
                    WorkspaceModels::Own(models)
                }
            }
            Err(_) => WorkspaceModels::Pending,
        };
        Some(FolderScan {
            skills,
            slash_commands: row["slashCommands"].as_array().cloned().unwrap_or_default(),
            slash_pending: Some(false),
            models,
        })
    };
    tokio::time::timeout(probe_timeout("copilot", 20_000, env), scan)
        .await
        .ok()
        .flatten()
}

fn limits(checked_at: &str, quota: &Value) -> Option<Value> {
    let mut windows = Vec::new();
    for (id, label) in [
        ("premium_interactions", "Monthly"),
        ("chat", "Monthly chat"),
    ] {
        let entry = &quota["quotaSnapshots"][id];
        if entry["isUnlimitedEntitlement"] == true || entry["entitlementRequests"] == 0 {
            continue;
        }
        let Some(left) = entry["remainingPercentage"].as_f64() else {
            continue;
        };
        let mut window = json!({"id":id,"kind":"monthly","label":label,
          "usedPercent":super::js_number(super::clamp_percent(100.0 - left))});
        if let Some(reset) = entry["resetDate"]
            .as_str()
            .and_then(|raw| chrono::DateTime::parse_from_rfc3339(raw).ok())
        {
            if reset.timestamp_millis() > crate::platform::now_ms() {
                window["resetsAt"] = json!(crate::auth_service::iso(reset.timestamp_millis()));
                if let Some(start) = reset.checked_sub_months(chrono::Months::new(1)) {
                    window["windowDurationMins"] = json!((reset - start).num_minutes());
                }
            }
        }
        if entry["usageAllowedWithExhaustedQuota"] == true
            || entry["overageAllowedWithExhaustedQuota"] == true
        {
            window["overageAllowed"] = json!(true);
        }
        windows.push(window);
    }
    (!windows.is_empty()).then(|| super::usage_limits(checked_at, windows))
}

pub(super) async fn check(config: &Value, env: &ProcessEnv, state: &Path) -> Draft {
    let mut draft = Draft {
        checked_at: now_iso(),
        status: "error",
        auth: json!({"status":"unknown"}),
        models: models(config, &Value::Null),
        extra: vec![(
            "setup",
            json!({"canAuthenticate":!has_token(env),"canInstall":false}),
        )],
        ..Draft::default()
    };
    let probe = async {
        let mut client = open(config, env, state).await?;
        draft.installed = true;
        draft.version = client.version.clone();
        let status = client.call("auth.getStatus", json!({})).await?;
        if status["isAuthenticated"] != true {
            draft.auth = json!({"status":"unauthenticated"});
            draft.message = Some(if has_token(env) {
                "GitHub Copilot did not accept the configured GitHub token.".into()
            } else {
                "Sign in to GitHub Copilot in Settings or run copilot login on this environment."
                    .into()
            });
            return Ok(());
        }
        draft.auth = json!({"status":"authenticated","canLogout":status["authType"]=="user" && !has_token(env)});
        if let Some(login) = status["login"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            draft.auth["email"] = json!(login);
        }
        let listed = client.call("models.list", json!({})).await?;
        draft.models = models(config, &listed);
        if draft.models.len() > 1
            || listed["models"]
                .as_array()
                .is_some_and(|models| !models.is_empty())
        {
            draft.status = "ready";
        } else {
            draft.status = "warning";
            draft.message = Some("GitHub Copilot returned no models.".into());
        }
        if let Ok(quota) = client.call("account.getQuota", json!({})).await {
            draft.usage_limits = limits(&draft.checked_at, &quota);
        }
        if let Ok(agents) = agents::discover(&mut client, None).await {
            with_agents(&mut draft.models, &agents);
        }
        draft.skills = skills(&mut client, None).await.unwrap_or_default();
        Ok::<_, Failure>(())
    };
    let result = tokio::time::timeout(probe_timeout("copilot", 20_000, env), probe)
        .await
        .unwrap_or(Err(Failure::Timeout));
    if let Err(error) = result {
        if !matches!(draft.status, "ready" | "warning") {
            draft.installed = error != Failure::Missing;
            draft.message = Some(error.message().to_owned());
        }
    }
    draft
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn copilot_folder_scan_preserves_capabilities_and_projects_only_public_metadata() {
        use crate::local_services::provider_turns::copilot::tests::fixture;
        let dir = tempfile::tempdir().unwrap();
        let spec = fixture(dir.path());
        let project = dir.path().join("project");
        std::fs::create_dir(&project).unwrap();
        let cwd = project.to_str().unwrap();
        let config = json!({"binaryPath":spec.provider.unwrap().binary_path});
        let mut env = environment(&[
            ("TEST_COPILOT_CASE".into(), "probe".into()),
            ("TEST_PROJECT".into(), cwd.into()),
        ]);
        let machine = check(&config, &env, dir.path()).await;
        assert_eq!(machine.status, "ready");
        assert_eq!(
            machine.models[0]["capabilities"]["optionDescriptors"][0]["options"][1]["id"],
            "personal"
        );
        let mut row = json!({"models":machine.models,"slashCommands":[]});
        let custom = json!({"slug":"custom","isCustom":true,"capabilities":{"contextWindow":100000,
            "optionDescriptors":[{"id":"effort"},{"id":"agent"}]}});
        row["models"].as_array_mut().unwrap().push(custom);
        let scan = folder_scan(&config, &env, dir.path(), cwd, &row)
            .await
            .unwrap();
        assert_eq!(
            scan.skills,
            vec![json!({"name":"test","path":"/demo/SKILL.md","enabled":true,
            "scope":"project","description":"A skill","userInvocable":false})]
        );
        let WorkspaceModels::Own(models) = scan.models else {
            panic!("workspace models missing")
        };
        assert_eq!(models.len(), 3);
        for model in &models {
            let options = model["capabilities"]["optionDescriptors"]
                .as_array()
                .unwrap();
            assert_eq!(options.iter().filter(|v| v["id"] == "agent").count(), 1);
            assert_eq!(
                options.last().unwrap()["options"],
                json!([
                    {"id":"default","label":"Default","isDefault":true},
                    {"id":"review","label":"Review","description":"Review code"}
                ])
            );
        }
        assert_eq!(models[2]["capabilities"]["contextWindow"], 100000);
        assert_eq!(
            models[2]["capabilities"]["optionDescriptors"][0]["id"],
            "effort"
        );
        assert!(!json!(models).to_string().contains("DO_NOT_LOG"));
        assert!(!json!(models).to_string().contains(".agent.md"));
        env.insert("TEST_COPILOT_CASE".into(), "probe-old".into());
        let old = folder_scan(&config, &env, dir.path(), cwd, &row)
            .await
            .unwrap();
        assert!(matches!(old.models, WorkspaceModels::Pending));
    }

    #[test]
    fn copilot_honors_instance_tokens_and_filters_disabled_or_duplicate_models() {
        let clean = environment(&[]);
        assert!(!has_token(&clean));
        let own = environment(&[("GH_TOKEN".into(), "explicit".into())]);
        assert!(has_token(&own));
        let listed = json!({"models":[{"id":"auto"},{"id":"test","name":"Test"},
            {"id":"test"},{"id":"blocked","policy":{"state":"disabled"}}]});
        let all = models(&json!({}), &listed);
        let names: Vec<_> = all
            .iter()
            .map(|row| row["slug"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["auto", "test"]);
    }

    #[test]
    fn copilot_limits_ignore_unlimited_and_empty_plans_and_clip_bad_counters() {
        let quota = json!({"quotaSnapshots":{
            "premium_interactions":{"remainingPercentage":74,"usageAllowedWithExhaustedQuota":true},
            "chat":{"remainingPercentage":0,"isUnlimitedEntitlement":true}
        }});
        let info = limits("2026-06-01T00:00:00Z", &quota).unwrap();
        assert_eq!(
            info["windows"],
            json!([{"id":"premium_interactions","kind":"monthly","label":"Monthly","usedPercent":26,"overageAllowed":true}])
        );
        assert!(limits(
            "2026-06-01T00:00:00Z",
            &json!({"quotaSnapshots":{"chat":{"entitlementRequests":0,"remainingPercentage":0}}})
        )
        .is_none());
        assert_eq!(
            limits(
                "2026-06-01T00:00:00Z",
                &json!({"quotaSnapshots":{"chat":{"remainingPercentage":-1}}})
            )
            .unwrap()["windows"][0]["usedPercent"],
            100
        );
    }
}

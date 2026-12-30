use super::Session;
use crate::contracts::RpcContract;
use serde_json::Value;
const READ: &str = "orchestration:read";
const OPERATE: &str = "orchestration:operate";
const PROVIDERS: &str = "providers:manage";
const SETTINGS: &str = "settings:write";
const FILES: &str = "filesystem:read";

pub(crate) fn legacy_scope(scope: &str) -> &str {
    match scope {
        "filesystem:read" | "diagnostics:read" => READ,
        "settings:write"
        | "providers:manage"
        | "environment:maintain"
        | "preview:operate"
        | "source-control:write"
        | "filesystem:write" => OPERATE,
        "terminal:read" => "terminal:operate",
        // Clients with the original scope list read it as the relay write it refines.
        "relay:configure" => "relay:write",
        s => s,
    }
}

fn references_secret(v: &Value) -> bool {
    match v {
        Value::Object(fields) => {
            fields.get("provider").is_some_and(Value::is_string)
                && fields.get("reference").is_some_and(Value::is_string)
                || fields.values().any(references_secret)
        }
        Value::Array(values) => values.iter().any(references_secret),
        _ => false,
    }
}
pub(crate) fn project_scopes(params: &Value) -> Vec<&'static str> {
    let mut required = vec![OPERATE];
    if params["type"] != "project.delete" && params.get("scripts").is_some() {
        required.push(SETTINGS);
        if references_secret(&params["scripts"]) {
            required.push(PROVIDERS)
        }
    }
    required
}
fn settings_scopes(p: &Value) -> Vec<&'static str> {
    let patch = &p["patch"];
    let mut providers = p.get("providerInstanceMutation").is_some() || references_secret(patch);
    let mut settings = patch["secretProviders"]
        .as_object()
        .is_some_and(|m| m.values().any(Value::is_null));
    let mut access = false;
    for key in patch.as_object().into_iter().flat_map(|m| m.keys()) {
        match key.as_str() {
            "requireConnectDeviceApproval" | "enablePreviewTunnel" => access = true,
            "providers"
            | "providerInstances"
            | "usageLimitSources"
            | "textGenerators"
            | "secretProviders"
            | "autoUpdateProviders"
            | "mcpServers" => providers = true,
            _ => settings = true,
        }
    }
    let mut projects = patch["projectSettingsOverrides"]
        .as_object()
        .into_iter()
        .flat_map(|map| map.values());
    providers |= patch.get("removeProjectMcpServer").is_some()
        || patch.get("setProjectMcpServer").is_some()
        || projects.clone().any(|row| {
            row["mcpServers"].as_object().is_some_and(|servers| {
                servers
                    .values()
                    .any(|server| server.get("transport").is_some())
            })
        });
    let scripts = patch.get("defaultProjectScripts").is_some()
        || patch["projectScriptOverrides"]
            .as_object()
            .is_some_and(|rows| rows.values().any(|s| !s.is_null()))
        || projects.any(|row| row.get("defaultProjectScripts").is_some());
    let mut scopes = Vec::new();
    if settings || (!providers && !access) {
        scopes.push(SETTINGS)
    }
    if providers {
        scopes.push(PROVIDERS)
    }
    if access {
        scopes.push("access:write")
    }
    if scripts {
        scopes.push(OPERATE);
    }
    scopes
}
pub(crate) fn missing_rpc(session: &Session, rpc: &RpcContract, p: &Value) -> Option<&'static str> {
    let scopes = match rpc.tag {
        "projects.mutate" => project_scopes(p),
        // Reading a named host secret additionally requires provider management.
        // Typed card fields may themselves be named "provider" or "reference".
        "secrets.storePasted" if p.get("reference").is_some() => vec![OPERATE, PROVIDERS],
        "secrets.answerRequest" if p["answer"]["type"] == "reference" => vec![OPERATE, PROVIDERS],
        "server.updateSettings" => settings_scopes(p),
        "server.getWrappedHistory" => vec!["diagnostics:read", READ],
        "server.retryResourceTelemetry" => vec!["environment:maintain", "diagnostics:read"],
        "assets.createUrl"
            if matches!(
                p["resource"]["_tag"].as_str(),
                Some("workspace-file" | "media-file" | "draft-workspace-file")
            ) || p["resource"]["_tag"] == "native-app-icon"
                && p["resource"]["app"]["_tag"] == "app-path" =>
        {
            vec![FILES]
        }
        "device.simlockIdentity" | "device.easAccount" | "server.listTextGeneratorModels"
            if references_secret(p) =>
        {
            vec![SETTINGS, PROVIDERS]
        }
        "git.preparePullRequestThread" if p["mode"] == "worktree" && p["threadId"].is_string() => {
            vec![rpc.scope, OPERATE]
        }
        "git.runStackedAction"
            if p["threadId"].is_string()
                && matches!(p["action"].as_str(), Some("create_pr" | "commit_push_pr")) =>
        {
            vec![rpc.scope, READ]
        }
        "device.list" if p["retryHostId"].is_string() || p["updateTool"].is_string() => {
            vec![OPERATE]
        }
        _ => vec![rpc.scope],
    };
    scopes.into_iter().find(|scope| !session.has(scope))
}
pub(crate) fn http_scopes(path: &str, method: &str) -> Vec<&'static str> {
    match path {
        "/api/preview/open" => vec!["preview:operate"],
        "/api/connect/link-state" | "/api/connect/reachability" => vec!["relay:read"],
        "/api/connect/link-proof" | "/api/connect/relay-config" => vec!["relay:configure"],
        p if p.starts_with("/api/connect/") => vec!["relay:write"],
        "/api/voice/models/link" | "/api/voice/synthesis/local/models/link" => {
            vec![SETTINGS, FILES]
        }
        "/api/voice/models/download"
        | "/api/voice/models/select"
        | "/api/voice/models/cancel"
        | "/api/voice/models/remove"
        | "/api/voice/models/unload"
        | "/api/voice/acceleration"
        | "/api/voice/model-unload-timeout"
        | "/api/voice/synthesis/local/models/download"
        | "/api/voice/synthesis/local/models/cancel"
        | "/api/voice/synthesis/local/models/remove"
        | "/api/voice/cloud/openrouter/sign-in"
        | "/api/voice/cloud/openrouter/sign-in/code"
        | "/api/voice/cloud/openrouter/sign-in/status" => vec![SETTINGS],
        p if p.starts_with("/api/voice/cloud/") && p.ends_with("/key") => vec![SETTINGS],
        p if p.starts_with("/api/voice/") => vec![OPERATE],
        "/api/pull-requests/diff" => vec![READ],
        _ if method == "GET" || method == "HEAD" => vec![READ],
        _ => vec![OPERATE],
    }
}

#[cfg(test)]
mod release_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn typing_a_value_and_asking_the_host_to_read_a_vault_have_distinct_permissions() {
        let mut session: Session = serde_json::from_value(json!({
            "id":"test","method":"test","permissions":[OPERATE],"expires":100,"owner":false
        }))
        .unwrap();
        let missing = |session: &Session, method, params| {
            let rpc = crate::RPC_CONTRACTS
                .iter()
                .find(|rpc| rpc.tag == method)
                .unwrap();
            missing_rpc(session, rpc, &params)
        };
        assert_eq!(
            missing(&session, "secrets.storePasted", json!({"value":"inline"})),
            None
        );
        assert_eq!(
            missing(
                &session,
                "secrets.answerRequest",
                json!({"answer":{"type":"save","values":{"reference":"typed"}}})
            ),
            None
        );
        let paste =
            json!({"reference":{"provider":"vault","reference":"op://Private/key/password"}});
        let card = json!({"answer":{"type":"reference","reference":paste["reference"]}});
        assert_eq!(
            missing(&session, "secrets.storePasted", paste.clone()),
            Some(PROVIDERS)
        );
        assert_eq!(
            missing(&session, "secrets.answerRequest", card),
            Some(PROVIDERS)
        );
        session.permissions.push(PROVIDERS.into());
        assert_eq!(missing(&session, "secrets.storePasted", paste), None);
    }

    #[test]
    fn recap_requires_both_usage_and_thread_read_access() {
        let rpc = crate::RPC_CONTRACTS
            .iter()
            .find(|rpc| rpc.tag == "server.getWrappedHistory")
            .unwrap();
        for (permissions, expected) in [
            (vec![READ], Some("diagnostics:read")),
            (vec!["diagnostics:read"], Some(READ)),
            (vec![READ, "diagnostics:read"], None),
        ] {
            let session: Session = serde_json::from_value(json!({
                "id":"s","method":"test","permissions":permissions,"expires":100,"owner":false
            }))
            .unwrap();
            assert_eq!(missing_rpc(&session, rpc, &json!({})), expected);
        }
    }

    #[test]
    fn host_commands_require_the_matching_scopes() {
        for (patch, want) in [
            (json!({"autoUpdateProviders":true}), vec![PROVIDERS]),
            (
                json!({"setAgentMcpServerOff":{"name":"local","off":true}}),
                vec![SETTINGS],
            ),
            (json!({"defaultProjectScripts":[]}), vec![SETTINGS, OPERATE]),
            (
                json!({"setProjectMcpServer":{"projectId":"p","name":"fixture","server":{"enabled":true}}}),
                vec![SETTINGS, PROVIDERS],
            ),
            (
                json!({"removeProjectMcpServer":{"projectId":"p","name":"fixture"}}),
                vec![SETTINGS, PROVIDERS],
            ),
            (
                json!({"projectSettingsOverrides":{"p":{"mcpServers":{"fixture":{"transport":"stdio"}}}}}),
                vec![SETTINGS, PROVIDERS],
            ),
        ] {
            assert_eq!(settings_scopes(&json!({"patch":patch})), want);
        }
        assert_eq!(
            http_scopes("/api/preview/open", "POST"),
            vec!["preview:operate"]
        );
    }
}

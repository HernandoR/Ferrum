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

pub(crate) fn is_logout_text(text: &Value) -> bool {
    text.as_str()
        .is_some_and(|s| crate::settings::schema::trim(s).eq_ignore_ascii_case("/logout"))
}

fn sends_provider_sign_out_prompt(method: &str, p: &Value) -> bool {
    let message = match (method, p["type"].as_str()) {
        ("orchestration.launchThread", _) => &p["initialMessage"],
        ("orchestration.dispatchCommand", Some("message.dispatch")) => p,
        // Omitted attachments are inherited. The stateful check must use
        // the queued message's attachments before this edit can be accepted.
        ("orchestration.dispatchCommand", Some("queued-run.edit"))
            if p.get("attachments").is_some() =>
        {
            p
        }
        ("orchestration.dispatchCommand", Some("delegated_task.request")) => {
            return is_logout_text(&p["task"])
        }
        _ => return false,
    };
    is_logout_text(&message["text"]) && message["attachments"].as_array().is_none_or(Vec::is_empty)
}

pub(crate) fn missing_rpc(session: &Session, rpc: &RpcContract, p: &Value) -> Option<&'static str> {
    let scopes = match rpc.tag {
        "projects.mutate" => project_scopes(p),
        // A pairing returns a credential the requester can use. Require the
        // permissions it conveys here, in addition to managing access.
        "peerLinks.pairLink" => match p["access"].as_str() {
            Some("read-only") => vec![rpc.scope, READ],
            Some("approval-required" | "auto-accept-edits" | "auto") => {
                vec![rpc.scope, READ, OPERATE]
            }
            // Never give an unrecognized access mode a lower permission bar.
            _ => vec![rpc.scope, READ, OPERATE, SETTINGS, "source-control:write"],
        },
        "guestShare.create" => vec![rpc.scope, READ],
        "server.checkSecretSource" => vec![rpc.scope, PROVIDERS],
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
        _ if sends_provider_sign_out_prompt(rpc.tag, p) => vec![rpc.scope, PROVIDERS],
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

    // Exercise the shared native/worker RPC gate without invoking a provider,
    // issuing a share or contacting another environment.
    fn requires_exactly(method: &str, input: &Value, required: &[&str]) {
        let check = |permissions: &[&str]| {
            let session: Session = serde_json::from_value(json!({
                "id":"s","method":"test","permissions":permissions,"expires":100,"owner":false
            }))
            .unwrap();
            crate::dispatch::check(&session, method, input)
        };
        assert!(check(required).is_ok(), "{method}");
        for (index, &missing) in required.iter().enumerate() {
            let mut granted = required.to_vec();
            granted.remove(index);
            let Err(crate::rpc_protocol::Reply::Failure(reason)) = check(&granted) else {
                panic!("{method} did not reject missing {missing}");
            };
            let error = &reason["error"];
            assert_eq!(error["_tag"], "EnvironmentAuthorizationError");
            assert_eq!(error["requiredPermission"], missing, "{method}");
            assert_eq!(error["requiredScope"], legacy_scope(missing), "{method}");
        }
    }

    #[test]
    fn pairing_requires_the_permissions_the_link_will_hold() {
        for access in [
            "read-only",
            "approval-required",
            "auto-accept-edits",
            "auto",
            "full-access",
        ] {
            let mut required = vec!["access:write", READ];
            if access != "read-only" {
                required.push(OPERATE);
            }
            if access == "full-access" {
                required.extend([SETTINGS, "source-control:write"]);
            }
            requires_exactly(
                "peerLinks.pairLink",
                &json!({"environmentId":"peer","access":access}),
                &required,
            );
        }
    }

    #[test]
    fn granting_guest_access_requires_reading_the_shared_thread() {
        requires_exactly(
            "guestShare.create",
            &json!({"threadId":"thread"}),
            &["access:write", READ],
        );
    }

    #[test]
    fn checking_a_named_secret_requires_provider_management() {
        requires_exactly(
            "server.checkSecretSource",
            &json!({"source":{"provider":"vault","reference":"op://Private/key/password"}}),
            &[SETTINGS, PROVIDERS],
        );
    }

    #[test]
    fn only_an_unattached_logout_prompt_requires_provider_management() {
        let mut launch = json!({
            "commandId":"start","projectId":"project","title":"Thread",
            "modelSelection":{"instanceId":"codex","model":"model"},
            "runtimeMode":"auto","interactionMode":"default",
            "workspaceStrategy":{"type":"local"}
        });
        requires_exactly("orchestration.launchThread", &launch, &[OPERATE]);
        let mut message = json!({
            "type":"message.dispatch","createdBy":"user","creationSource":"web",
            "commandId":"send","threadId":"thread","messageId":"message",
            "dispatchMode":{"type":"queue_after_active"}
        });
        let mut edit = json!({
            "type":"queued-run.edit","commandId":"edit","threadId":"thread","runId":"run"
        });
        for (text, attachments, needs_management) in [
            ("\u{feff} \t/LoGoUt\n", json!([]), true),
            ("/logout now", json!([]), false),
            ("/logout", json!([{"id":"file"}]), false),
        ] {
            let required = if needs_management {
                &[OPERATE, PROVIDERS][..]
            } else {
                &[OPERATE][..]
            };
            launch["initialMessage"] = json!({"text":text,"attachments":attachments});
            requires_exactly("orchestration.launchThread", &launch, required);
            for command in [&mut message, &mut edit] {
                command["text"] = json!(text);
                command["attachments"] = attachments.clone();
                requires_exactly("orchestration.dispatchCommand", command, required);
            }
        }

        // Without an explicit attachment list the payload alone cannot
        // establish whether this edit requests sign-out.
        edit.as_object_mut().unwrap().remove("attachments");
        edit["text"] = json!("/logout");
        requires_exactly("orchestration.dispatchCommand", &edit, &[OPERATE]);
    }

    #[test]
    fn a_delegated_logout_checks_the_task_as_an_unattached_prompt() {
        let mut command = json!({
            "type":"delegated_task.request","createdBy":"user","creationSource":"web",
            "commandId":"delegate","parentThreadId":"thread","parentRunId":"run",
            "parentNodeId":"node","modelSelection":{"instanceId":"codex","model":"model"},
            "runtimeMode":"auto","interactionMode":"default","task":" /LOGOUT "
        });
        requires_exactly(
            "orchestration.dispatchCommand",
            &command,
            &[OPERATE, PROVIDERS],
        );
        command["task"] = json!("Explain /logout");
        requires_exactly("orchestration.dispatchCommand", &command, &[OPERATE]);
    }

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

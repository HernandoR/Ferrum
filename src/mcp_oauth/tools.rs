//! The thread, project and environment tools `/mcp` serves to a signed-in
//! client: an outside agent, or another T3 Code server through a peer link.
//!
//! Reads come from the control state's store. Changes are orchestration
//! commands, dispatched through the same path as the WebSocket RPC
//! `orchestration.dispatchCommand`.
use super::{McpAccess, McpHost};
use serde_json::{json, Value};
use std::sync::{Arc, LazyLock};

mod agent_tools;
mod arguments;
mod attachments;
mod delegation;
mod widgets;
pub(crate) use delegation::resume_remote_followers;
mod devices;
#[allow(unused_imports)]
pub(crate) use devices::format_device_error;
mod forge;
mod handoff;
pub(crate) mod html;
mod issues;
#[allow(unused_imports)]
pub(crate) use issues::{parse_jira_issue_url, JiraIssueLink};
mod mcp_servers;
mod projects;
mod pull_requests;
mod secrets;
mod session;
mod theme;
mod threads;

/// Tools whose arguments are checked against their advertised schema first,
/// with the reference's wording, and the fields the reference declares as
/// tagged unions.
const CHECKED: &[(&str, &[(&str, &str)])] = &[
    ("t3_thread_update", &[]),
    ("t3_thread_organize", &[]),
    ("t3_thread_group", &[]),
    ("t3_thread_force_stop", &[]),
    ("t3_thread_configure", &[]),
    (
        "t3_thread_transfer",
        &[(
            "sourcePoint",
            r#"{ readonly "type": "latest_stable", ... } | { readonly "type": "run", ... } | { readonly "type": "checkpoint", ... }"#,
        )],
    ),
    ("t3_queue", &[]),
    ("t3_submit_output", &[]),
    ("t3_feedback", &[]),
    ("t3_pending_request", &[]),
    ("t3_workflow_stop", &[]),
    ("t3_workflow", &[]),
    ("t3_thread_search", &[]),
    ("t3_project_update", &[]),
    ("t3_project_delete", &[]),
    ("t3_project_clone", &[]),
    ("t3_environment_preferences_update", &[]),
    ("t3_worktree_list", &[]),
    ("t3_theme_read", &[]),
    ("send_to_user", &[]),
    ("t3_background_wait", &[]),
    ("tool_search", &[]),
    // Scheduled tasks (batch 6).
    ("t3_widget_set", &[]),
    ("t3_widget_list", &[]),
    ("t3_widget_delete", &[]),
    ("list_scheduled_tasks", &[]),
    ("schedule_task", &[]),
    ("delete_scheduled_task", &[]),
    ("run_scheduled_task_now", &[]),
    // Delegation (batch 4b).
    ("delegate_task", &[]),
    ("task_status", &[]),
    ("task_cancel", &[]),
    ("create_threads", &[]),
    ("request_secret", &[]),
    ("t3_attachment_prepare_upload", &[]),
    ("t3_attachment_discard", &[]),
    ("t3_thread_send_attachments", &[]),
    ("html_preview", &[]),
    ("html_render", &[]),
    // Pull requests and issues (batch 7).
    ("link_pull_request", &[]),
    ("link_pull_requests", &[]),
    ("unlink_pull_request", &[]),
    ("unlink_pull_requests", &[]),
    ("list_thread_pull_requests", &[]),
    ("watch_pull_request", &[]),
    ("unwatch_pull_request", &[]),
    ("write_pull_request_guides", &[]),
    ("read_pull_request_guide", &[]),
    ("pull_request_list", &[]),
    ("pull_request_read", &[]),
    ("ci_logs", &[]),
    ("ci_rerun", &[]),
    ("pull_request_create", &[]),
    ("pull_request_update", &[]),
    ("pull_request_merge", &[]),
    ("pull_request_review", &[]),
    ("pull_request_respond", &[]),
    ("list_issues", &[]),
    ("read_issue", &[]),
    ("create_issue", &[]),
    ("comment_on_issue", &[]),
    ("set_issue_state", &[]),
    ("link_issue", &[]),
    ("unlink_issue", &[]),
    ("list_thread_issues", &[]),
    // Worktree and preview session controls (agent-tools audit).
    ("t3_worktree_status", &[]),
    ("t3_worktree_handoff", &[]),
    ("t3_preview_list", &[]),
    ("t3_preview_close", &[]),
    // Chromium preview automation.
    ("preview_evaluate", &[]),
    ("preview_set_appearance", &[]),
    // Chromium viewport sizing.
    ("preview_resize", &[]),
    ("preview_open", &[]),
    ("preview_navigate", &[]),
    ("preview_snapshot", &[]),
    ("preview_act", &[]),
    ("preview_wait_for", &[]),
    ("preview_status", &[]),
    ("preview_dialog", &[]),
    ("preview_recording_start", &[]),
    ("preview_recording_stop", &[]),
    // Device hub and sessions.
    ("device_list", &[]),
    ("device_open", &[]),
    ("device_screenshot", &[]),
    ("device_close", &[]),
];

/// The reference's agent tools that Rust serves. `tools.json` holds every tool
/// the pinned reference advertises; `scripts/update_agent_tools.py` regenerates
/// it and the checklist in docs/agent-tools.md, which reads this list.
const SERVED: &[&str] = &[
    "orchestrator_capabilities",
    "t3_thread_list",
    "t3_thread_read",
    "t3_thread_send",
    "t3_thread_wait",
    "t3_thread_interrupt",
    "t3_thread_force_stop",
    "t3_environment_links",
    "t3_environment_link",
    "t3_environment_unlink",
    "t3_thread_launch",
    "t3_project_list",
    "t3_project_read",
    "t3_project_create",
    "t3_environment_read",
    "t3_thread_update",
    "t3_thread_organize",
    "t3_thread_group",
    "t3_thread_configure",
    "t3_thread_transfer",
    "t3_queue",
    "t3_submit_output",
    "t3_feedback",
    "t3_pending_request",
    "t3_workflow_stop",
    "t3_workflow",
    "t3_thread_search",
    "t3_project_update",
    "t3_project_delete",
    "t3_project_clone",
    "t3_environment_preferences_update",
    "t3_worktree_list",
    // Themes (batch 3b).
    "t3_theme_read",
    "t3_theme_set",
    // The calling thread's session (batch 4a).
    "send_to_user",
    "t3_background_wait",
    // Scheduled tasks (batch 6).
    "t3_widget_set",
    "t3_widget_list",
    "t3_widget_delete",
    "list_scheduled_tasks",
    "schedule_task",
    "delete_scheduled_task",
    "run_scheduled_task_now",
    // Delegation (batch 4b).
    "delegate_task",
    "task_status",
    "task_cancel",
    "create_threads",
    // Secrets the user gives the agent.
    "request_secret",
    // Pages an agent checks and shows.
    "html_preview",
    "html_render",
    // Attachments an agent uploads and sends.
    "t3_attachment_prepare_upload",
    "t3_attachment_discard",
    "t3_thread_send_attachments",
    // Pull requests and issues (batch 7).
    "link_pull_request",
    "link_pull_requests",
    "unlink_pull_request",
    "unlink_pull_requests",
    "list_thread_pull_requests",
    "watch_pull_request",
    "unwatch_pull_request",
    "write_pull_request_guides",
    "read_pull_request_guide",
    "pull_request_list",
    "pull_request_read",
    "ci_logs",
    "ci_rerun",
    "pull_request_create",
    "pull_request_update",
    "pull_request_merge",
    "pull_request_review",
    "pull_request_respond",
    "list_issues",
    "read_issue",
    "create_issue",
    "comment_on_issue",
    "set_issue_state",
    "link_issue",
    "unlink_issue",
    "list_thread_issues",
    // Worktree and preview session controls (agent-tools audit).
    "t3_worktree_status",
    "t3_worktree_handoff",
    "t3_preview_list",
    "t3_preview_close",
    // Chromium preview automation.
    "preview_evaluate",
    "preview_set_appearance",
    // Chromium viewport sizing.
    "preview_resize",
    // Chromium preview lifecycle, inspection and interaction.
    "preview_open",
    "preview_navigate",
    "preview_snapshot",
    "preview_act",
    "preview_wait_for",
    // Chromium preview status and dialogs.
    "preview_status",
    "preview_dialog",
    "preview_recording_start",
    "preview_recording_stop",
    // Device hub and sessions.
    "device_list",
    "device_open",
    "device_screenshot",
    "device_close",
    // Thread handoff and MCP server configuration (v0.1.15).
    "t3_thread_handoff",
    "t3_thread_import",
    "t3_mcp_servers_read",
    "t3_mcp_server_update",
];

#[cfg(feature = "native")]
pub(crate) fn is_served_tool(name: &str) -> bool {
    SERVED.contains(&name)
}

/// The tools only the Linked environments beta lists (`hiddenWhileLinksOff`).
/// Their `environmentId` names a machine; it is never a target to act in.
const LINKS_ONLY: &str = "hiddenWhileLinksOff";

/// The reference's agent tools this server does not serve yet, which
/// instructions sent to an agent leave out (`crate::agent_instructions`).
pub(crate) fn unserved_tool_names() -> Vec<String> {
    let reference: Value =
        serde_json::from_str(include_str!("tools.json")).expect("MCP tool definitions");
    reference["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["name"].as_str())
        .filter(|name| !SERVED.contains(name))
        .map(str::to_owned)
        .collect()
}

/// The reference's definitions of the tools served here, as `tools/list`
/// returns them, in the reference's order, each with whom it is listed to.
static SERVED_TOOLS: LazyLock<Vec<(Value, String)>> = LazyLock::new(|| {
    let reference: Value =
        serde_json::from_str(include_str!("tools.json")).expect("MCP tool definitions");
    let tools = reference["tools"]
        .as_array()
        .expect("MCP tool definitions")
        .iter()
        .filter_map(|tool| {
            let name = tool["name"].as_str().filter(|n| SERVED.contains(n))?;
            let listed = reference["listedTo"][name].as_str().unwrap_or("everyone");
            Some((tool.clone(), listed.to_owned()))
        })
        .collect::<Vec<_>>();
    assert_eq!(tools.len(), SERVED.len(), "SERVED names an unknown tool");
    tools
});

/// The served tools every caller is listed.
pub(super) static TOOLS: LazyLock<Value> = LazyLock::new(|| {
    Value::Array(
        SERVED_TOOLS
            .iter()
            .filter(|(_, listed)| listed == "everyone")
            .map(|(tool, _)| tool.clone())
            .collect(),
    )
});

/// `t3-tool-exposure` header values (`McpToolExposureMode`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ToolExposureMode {
    Full,
    Deferred,
    DeferredProxy,
}

impl ToolExposureMode {
    pub(super) fn parse(value: Option<&str>) -> Self {
        match value.map(str::trim) {
            Some("deferred") => Self::Deferred,
            Some("deferred-proxy") => Self::DeferredProxy,
            _ => Self::Full,
        }
    }
}

/// `tool_search`, which only a provider session that defers its tools lists.
static TOOL_SEARCH: LazyLock<Value> = LazyLock::new(|| {
    let reference: Value =
        serde_json::from_str(include_str!("tools.json")).expect("MCP tool definitions");
    reference["toolSearch"].clone()
});

/// `tool_call`, which only a `deferred-proxy` provider session lists (`McpHttpServer.ts`).
static TOOL_CALL: LazyLock<Value> = LazyLock::new(|| {
    json!({
        "name": "tool_call",
        "description": "Invoke any T3 Code MCP tool by exact name (find schemas with tool_search first).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "Exact T3 MCP tool name."},
                "arguments": {"type": "object", "description": "Arguments object for that tool."}
            },
            "required": ["name"]
        },
        "annotations": {
            "readOnlyHint": false,
            "openWorldHint": false
        }
    })
});

/// The reference checks the calling thread's project at authentication and caches
/// the answer for one minute. An outside client has no project restriction.
pub(super) async fn thread_has_forge<S: McpHost>(host: &S, granted: &McpAccess) -> bool {
    let Some(scope) = &granted.thread else {
        return true;
    };
    let key = &scope.thread_id;
    let now = crate::platform::now_ms();
    let cache = &host.oauth().thread_forges;
    {
        let mut cache = cache.lock().expect("thread forge cache");
        if let Some(entry) = cache.shift_remove(key) {
            if entry.0 > now {
                cache.insert(key.clone(), entry);
                return entry.1;
            }
        }
    }

    let store = host.control_state().store.read().await;
    let Some(thread) = store.threads.get(key) else {
        return true;
    };
    let project = store.project_rows.get(&thread.project_id).cloned();
    drop(store);
    let supported = project.is_some_and(|project| {
        let row = host.project_row(&project);
        matches!(
            row["repositoryIdentity"]["provider"].as_str(),
            Some(
                "github"
                    | "bitbucket"
                    | "gitlab"
                    | "forgejo"
                    | "azure-devops"
                    | "gitcafe"
                    | "cursor-origin"
            )
        )
    });
    let mut cache = cache.lock().expect("thread forge cache");
    if cache.len() >= 1000 {
        cache.shift_remove_index(0);
    }
    cache.insert(key.clone(), (now + 60_000, supported));
    supported
}

/// Whether `caller` may see a tool listed to `listed` (its `McpSchema.EnabledWhen`):
/// thread-only tools need a thread credential; links tools, the beta on.
/// This server issues no credential to a subagent, so `hiddenFromSubagents`
/// never hides a tool here.
fn visible_to<S: McpHost>(host: &S, granted: &McpAccess, listed: &str) -> bool {
    match listed {
        "hiddenWhileHomeWidgetsOff" => crate::feature_flags::home_widgets(),
        LINKS_ONLY => host.linked_environments_enabled(),
        "hiddenWhileThreadGroupsOff" => host.thread_groups_enabled(),
        "linkedCallersOnly" => granted.peer_link,
        "hiddenFromOutsideClients" => granted.thread.is_some(),
        // `hiddenWhileFeedbackOff`: listed while agent feedback is on.
        "hiddenWhileFeedbackOff" => host.settings()["agentFeedback"]["mode"]
            .as_str()
            .is_some_and(|mode| mode != "off"),
        "hiddenFromThreads" => granted.thread.is_none(),
        // `hiddenWithoutBackgroundWait`: a thread whose provider can hold for
        // background work (the reference's `supportsBackgroundWait`).
        "hiddenWithoutBackgroundWait" => granted.thread.as_ref().is_some_and(|scope| {
            let settings = host.settings();
            let driver = settings["providerInstances"][&scope.provider_instance_id]["driver"]
                .as_str()
                .unwrap_or(&scope.provider_instance_id)
                .to_owned();
            matches!(
                driver.as_str(),
                crate::workspace::provider::CLAUDE_AGENT
                    | crate::workspace::provider::ANTIGRAVITY
                    | crate::workspace::provider::OPENCODE
            )
        }),
        _ => true,
    }
}

/// T3 tools Codex registers on its direct-only MCP server (`t3-direct-tools: 1`).
const CODEX_DIRECT_ONLY_TOOLS: [&str; 2] = ["t3_thread_wait", "delegate_task"];

/// The tools `tools/list` offers `granted`, as the reference lists them: by
/// each tool's `EnabledWhen`, and for a provider session that sends
/// `t3-direct-tools: 1` only Codex's direct tools, or for `t3-tool-exposure`
/// (`deferred` or `deferred-proxy`) only the core set (plus dynamically loaded
/// tools in `deferred` mode, or `tool_call` in `deferred-proxy` mode).
pub(super) fn listed<S: McpHost>(
    host: &S,
    granted: &McpAccess,
    exposure: ToolExposureMode,
    direct_only: bool,
    forge: bool,
) -> Value {
    let direct_only = direct_only && granted.thread.is_some();
    let session = granted
        .thread
        .as_ref()
        .filter(|_| exposure != ToolExposureMode::Full && !direct_only)
        .map(|scope| scope.provider_session_id.as_str());
    let mut tools: Vec<Value> = SERVED_TOOLS
        .iter()
        .filter(|(_, listed)| {
            (forge || listed != "hiddenWithoutForge") && visible_to(host, granted, listed)
        })
        .filter(|(tool, _)| {
            let name = tool["name"].as_str().unwrap_or_default();
            if direct_only && !CODEX_DIRECT_ONLY_TOOLS.contains(&name) {
                return false;
            }
            session.is_none_or(|session| session::is_listed(session, name, exposure))
        })
        .map(|(tool, _)| sendable(tool))
        .collect();
    // The live server registers the HTML toolkit before send_to_user. The mocked
    // registration used to export tool definitions completes in the other order.
    if let (Some(send), Some(html)) = (
        tools.iter().position(|t| t["name"] == "send_to_user"),
        tools
            .iter()
            .rposition(|t| t["name"] == "html_preview" || t["name"] == "html_render"),
    ) {
        if send < html {
            tools[send..=html].rotate_left(1);
        }
    }
    if session.is_some() {
        tools.push(sendable(&TOOL_SEARCH));
        if exposure == ToolExposureMode::DeferredProxy {
            tools.push(sendable(&TOOL_CALL));
        }
    }
    Value::Array(tools)
}

/// Returns `name`'s advertised `inputSchema` if `name` is served and enabled for `granted`
/// (used by `tool_call` to enrich `InvalidParams` errors, matching `McpHttpServer.ts:1820-1838`).
pub(super) fn enabled_input_schema<S: McpHost>(
    host: &S,
    granted: &McpAccess,
    forge: bool,
    name: &str,
) -> Option<&'static Value> {
    SERVED_TOOLS
        .iter()
        .find(|(tool, listed)| {
            tool["name"] == name
                && (forge || listed != "hiddenWithoutForge")
                && visible_to(host, granted, listed)
        })
        .map(|(tool, _)| &tool["inputSchema"])
}

/// Refuses a tool a client from outside a thread is not offered, as if it did
/// not exist: the reference registers a thread-only tool for threads alone,
/// and `t3_background_wait` for threads whose provider can wait.
pub(super) fn callable<S: McpHost>(host: &S, caller: &Caller, name: &str) -> Result<(), Refusal> {
    let thread_only = matches!(name, "tool_search" | "tool_call")
        || SERVED_TOOLS
            .iter()
            .any(|(tool, listed)| tool["name"] == name && listed == "hiddenFromOutsideClients");
    let hidden = SERVED_TOOLS.iter().any(|(tool, listed)| {
        tool["name"] == name
            && matches!(
                listed.as_str(),
                "hiddenWithoutBackgroundWait"
                    | "hiddenWhileFeedbackOff"
                    | "hiddenFromThreads"
                    | "linkedCallersOnly"
                    | "hiddenWhileLinksOff"
                    | "hiddenWhileHomeWidgetsOff"
                    | "hiddenWhileThreadGroupsOff"
            )
            && !visible_to(host, &caller.granted, listed)
    });
    if (thread_only && caller.granted.thread.is_none()) || hidden {
        return Err(Refusal::Rpc(-32602, format!("Tool '{name}' not found")));
    }
    Ok(())
}

fn tool_definition(name: &str) -> Option<&'static Value> {
    if name == "tool_search" {
        return Some(&TOOL_SEARCH);
    }
    SERVED_TOOLS
        .iter()
        .map(|(tool, _)| tool)
        .find(|t| t["name"] == name)
}

/// A served tool as `tools/list` sends it: the MCP protocol layer the
/// reference uses (effect's `isToolOutputSchema`) leaves out an output schema
/// whose root is not a plain object, such as a union of answers.
/// `update_agent_tools.py` already leaves such schemas out of `tools.json`.
fn sendable(tool: &Value) -> Value {
    let mut tool = tool.clone();
    let output = &tool["outputSchema"];
    let keeps = output["type"] == "object"
        && output.get("properties").is_none_or(|p| {
            p.as_object()
                .is_some_and(|p| p.values().all(Value::is_object))
        })
        && output
            .get("required")
            .is_none_or(|r| r.as_array().is_some_and(|r| r.iter().all(Value::is_string)));
    if !keeps {
        if let Some(object) = tool.as_object_mut() {
            object.remove("outputSchema");
        }
    }
    tool
}

fn links_only(name: &str) -> bool {
    SERVED_TOOLS
        .iter()
        .any(|(tool, listed)| tool["name"] == name && listed == LINKS_ONLY)
}

const RUNTIME_MODES: [&str; 4] = [
    "approval-required",
    "auto-accept-edits",
    "auto",
    "full-access",
];
const TERMINAL: [&str; 5] = [
    "completed",
    "interrupted",
    "failed",
    "cancelled",
    "rolled_back",
];
const DEFAULT_WAIT_TIMEOUT_MS: i64 = 30_000;
const MAX_WAIT_TIMEOUT_MS: i64 = 45_000;
const WAIT_POLL_MS: u64 = 250;
const DEFAULT_THREAD_LIST_LIMIT: usize = 10;
const DEFAULT_THREAD_READ_LIMIT: usize = 10;
const DEFAULT_THREAD_RUN_LIMIT: usize = 1;
const DEFAULT_THREAD_ITEM_MAX_CHARS: usize = 500;
const THREAD_READ_TRUNCATED_NOTE: &str = "Some items are cut off (`textTruncated`). For the rest, raise `maxCharsPerItem`, or read again with that `itemId` and `textOffset=nextTextOffset`.";
/// The header a peer link sends with each call: the calling agent's modes there.
pub(super) const MODE_LIMIT_HEADER: &str = "t3-mode-limit";

/// How a tool call ends when it does not succeed.
pub(super) enum Refusal {
    /// A domain error rendered as its message by the reference toolkit.
    Text(String),
    /// A tagged domain error rendered as its message with `_meta["website.effect/toolError"]`.
    Tagged(&'static str, String),
    /// A JSON-RPC error: unknown tool or malformed arguments.
    Rpc(i32, String),
    /// A tool failure the agent reads (`OrchestratorMcpFailure`).
    Failure(&'static str, String),
}
type Outcome = Result<Value, Refusal>;

pub(super) fn text_errors(name: &str) -> bool {
    name.contains("pull_request")
        || matches!(
            name,
            "list_issues"
                | "read_issue"
                | "create_issue"
                | "comment_on_issue"
                | "set_issue_state"
                | "link_issue"
                | "unlink_issue"
                | "list_thread_issues"
        )
}

fn failure(code: &'static str, message: impl Into<String>) -> Refusal {
    Refusal::Failure(code, message.into())
}
fn invalid_arguments() -> Refusal {
    Refusal::Rpc(-32602, "Invalid tool arguments".into())
}

/// What one call may do: the token's access, narrowed by the modes the caller
/// runs in (`T3-Mode-Limit: <runtime>/<interaction>`).
pub(super) struct Caller {
    pub granted: McpAccess,
    pub runtime_limit: Option<String>,
    pub plan_only: bool,
    /// The thread a provider session's credential acts as, read for this call.
    pub thread: Option<ThreadCaller>,
    /// The origin this `/mcp` request reached (`McpInvocationContext.origin`).
    pub origin: Option<String>,
    /// The `t3-tool-exposure` mode sent on this `/mcp` request.
    pub tool_exposure: ToolExposureMode,
    pub question_cursor: Option<String>,
}

/// The calling thread, as a provider session's tools see it.
#[derive(Clone, Debug)]
pub(super) struct ThreadCaller {
    pub id: String,
    pub title: String,
    pub project_id: String,
    pub runtime_mode: String,
    pub interaction_mode: String,
    pub provider_instance_id: String,
    pub model: String,
    /// The thread's model options, as `[{id, value}]`.
    pub model_options: Value,
}

/// The thread `scope` acts as, if it still exists.
pub(super) async fn thread_caller<S: McpHost>(
    host: &S,
    scope: &super::ThreadScope,
) -> Option<ThreadCaller> {
    let store = host.control_state().store.read().await;
    let thread = find_thread(&store, &scope.thread_id).ok()?;
    let row = thread.shell();
    let summary_model = row["modelSelection"]["model"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    Some(ThreadCaller {
        id: thread.id.clone(),
        title: thread.title.clone(),
        project_id: thread.project_id.clone(),
        runtime_mode: row["runtimeMode"]
            .as_str()
            .unwrap_or("full-access")
            .to_owned(),
        interaction_mode: row["interactionMode"]
            .as_str()
            .unwrap_or("default")
            .to_owned(),
        provider_instance_id: row["providerInstanceId"]
            .as_str()
            .or(row["modelSelection"]["instanceId"].as_str())
            .unwrap_or(&scope.provider_instance_id)
            .to_owned(),
        model: summary_model,
        model_options: match &row["modelSelection"]["options"] {
            Value::Array(options) => Value::Array(options.clone()),
            _ => json!([]),
        },
    })
}

/// Whether `name` acts as its caller, so a thread credential whose thread is
/// gone cannot use it (`readCaller`).
pub(super) fn needs_caller(name: &str) -> bool {
    !matches!(
        name,
        "t3_project_list" | "t3_project_read" | "t3_environment_read" | "t3_mcp_servers_read"
    )
}

pub(super) fn calling_thread_missing() -> Refusal {
    failure("thread_not_found", "The calling thread was not found.")
}

fn rank(mode: &str) -> Option<usize> {
    RUNTIME_MODES.iter().position(|m| *m == mode)
}

impl Caller {
    pub(super) fn new(granted: McpAccess, limit: Option<&str>) -> Self {
        let (runtime, interaction) = limit
            .and_then(|l| l.split_once('/'))
            .map(|(r, i)| (Some(r.trim().to_owned()), i.trim() == "plan"))
            .unwrap_or((None, false));
        Self {
            granted,
            runtime_limit: runtime.filter(|r| rank(r).is_some()),
            plan_only: interaction,
            thread: None,
            origin: None,
            question_cursor: None,
            tool_exposure: ToolExposureMode::Full,
        }
    }
    /// The broadest runtime mode this call may start or drive work in, or
    /// `None` when it may only read.
    fn ceiling(&self) -> Option<&str> {
        if let Some(thread) = &self.thread {
            return Some(RUNTIME_MODES[rank(&thread.runtime_mode).unwrap_or(0)]);
        }
        let granted = rank(&self.granted.access)?;
        let limited = self
            .runtime_limit
            .as_deref()
            .and_then(rank)
            .unwrap_or(granted);
        Some(RUNTIME_MODES[granted.min(limited)])
    }
    fn interaction(&self) -> &'static str {
        if let Some(thread) = &self.thread {
            return if thread.interaction_mode == "plan" {
                "plan"
            } else {
                "default"
            };
        }
        if self.plan_only {
            "plan"
        } else {
            "default"
        }
    }
    fn writable(&self) -> Result<&str, Refusal> {
        self.ceiling().ok_or_else(|| {
            failure(
                "capability_denied",
                "This MCP client was approved with read-only access, so it cannot start or change work.",
            )
        })
    }
}

fn thread_link<S: McpHost>(host: &S, caller: &Caller, thread_id: &str, title: &str) -> String {
    let environment = host.environment_id();
    if caller.granted.peer_link || caller.thread.is_some() {
        let label = title
            .replace(['[', ']', '\\', '\r', '\n'], " ")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let href = format!("t3-thread://v2/{environment}/{thread_id}");
        let destination = if href.contains(['(', ')']) {
            format!("<{href}>")
        } else {
            href.clone()
        };
        if label.is_empty() {
            format!("<{href}>")
        } else {
            format!("[{label}]({destination})")
        }
    } else {
        let segment = |id: &str| {
            percent_encoding::utf8_percent_encode(id, percent_encoding::NON_ALPHANUMERIC)
                .to_string()
                .replace("%2D", "-")
                .replace("%5F", "_")
        };
        format!(
            "https://app.t3.codes/threads/{}/{}",
            segment(environment),
            segment(thread_id)
        )
    }
}

fn arg_str<'a>(args: &'a Value, key: &str) -> Result<Option<&'a str>, Refusal> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => Err(invalid_arguments()),
    }
}
fn arg_bool(args: &Value, key: &str) -> Result<Option<bool>, Refusal> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(invalid_arguments()),
    }
}
fn arg_count(args: &Value, key: &str, min: u64) -> Result<Option<u64>, Refusal> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .filter(|n| *n >= min)
            .map(Some)
            .ok_or_else(invalid_arguments),
    }
}
fn required<'a>(args: &'a Value, key: &str) -> Result<&'a str, Refusal> {
    arg_str(args, key)?.ok_or_else(invalid_arguments)
}

/// A thread's runs as `OrchestrationV2Run` rows, oldest first.
fn runs(projection: &Value) -> Vec<Value> {
    projection["runs"].as_array().cloned().unwrap_or_default()
}
fn latest(runs: &[Value]) -> Option<&Value> {
    runs.iter().max_by_key(|run| run["ordinal"].as_u64())
}
fn active(runs: &[Value]) -> Option<&Value> {
    runs.iter()
        .filter(|run| !TERMINAL.contains(&run["status"].as_str().unwrap_or("")))
        .max_by_key(|run| run["ordinal"].as_u64())
}
/// The thread's live run, newest first (`latestActiveRun`): a queued run is
/// not active.
fn live(runs: &[Value]) -> Option<&Value> {
    runs.iter()
        .filter(|run| {
            matches!(
                run["status"].as_str(),
                Some("preparing" | "starting" | "running" | "waiting")
            )
        })
        .max_by_key(|run| run["ordinal"].as_u64())
}
/// The thread's status (`threadStatus`): its live run's, else its latest
/// run's.
fn thread_status(runs: &[Value]) -> Value {
    live(runs)
        .or_else(|| latest(runs))
        .map_or(json!("idle"), |run| run["status"].clone())
}
fn snoozed(row: &Value) -> bool {
    row["snoozedUntil"].as_str().is_some_and(|until| {
        time::OffsetDateTime::parse(until, &time::format_description::well_known::Rfc3339)
            .is_ok_and(|at| at.unix_timestamp() * 1000 > crate::platform::now_ms())
    })
}

/// `THREAD_PULL_REQUEST_PREVIEW_LIMIT`.
const THREAD_PULL_REQUEST_PREVIEW_LIMIT: usize = 5;

/// `threadPullRequests`: a thread's linked pull requests as T3's tools show
/// them: up to 5 open ones, watched first, then the latest updated, each as
/// its key, URL, source, state and watch; with how many are linked (not
/// dismissed) and how many of those are open.
fn thread_pull_requests(links: &Value) -> (Vec<Value>, usize, usize) {
    // `visibleThreadPullRequests`: a dismissed stack link is not shown.
    let visible: Vec<&Value> = links
        .as_array()
        .into_iter()
        .flatten()
        .filter(|link| link["source"] != "stack-dismissed")
        .collect();
    let mut open: Vec<&Value> = visible
        .iter()
        .copied()
        .filter(|link| {
            !matches!(
                link["snapshot"]["state"].as_str(),
                Some("merged" | "closed")
            )
        })
        .collect();
    // `threadPullRequestUpdatedAtMs`.
    let updated_ms = |link: &Value| {
        link["snapshot"]["updatedAt"]
            .as_str()
            .or(link["linkedAt"].as_str())
            .and_then(|at| {
                time::OffsetDateTime::parse(at, &time::format_description::well_known::Rfc3339).ok()
            })
            .map_or(0, |at| at.unix_timestamp_nanos() / 1_000_000)
    };
    open.sort_by(|left, right| {
        let watched = |link: &Value| link.get("watch").is_some_and(|w| !w.is_null());
        watched(right)
            .cmp(&watched(left))
            .then_with(|| updated_ms(right).cmp(&updated_ms(left)))
    });
    let shown = open
        .iter()
        .take(THREAD_PULL_REQUEST_PREVIEW_LIMIT)
        .map(|link| {
            let watch = link.get("watch").filter(|w| !w.is_null());
            json!({
                "host": pull_request_host(link),
                "repository": link["repository"],
                "number": link["number"],
                "url": link["url"],
                "source": link["source"],
                "state": link["snapshot"]["state"],
                "watching": watch.is_some(),
                "watchStartedAt": watch.map_or(Value::Null, |w| w["startedAt"].clone()),
            })
        })
        .collect();
    (shown, visible.len(), open.len())
}

/// `normalizeThreadPullRequestKey`'s host: the link's own authority, taken from
/// its URL when that URL names the same repository and number, lowercased.
pub(crate) fn pull_request_host(link: &Value) -> String {
    let host = link["host"].as_str().unwrap_or_default();
    let authority = link["authority"].as_str().or_else(|| {
        let url = link["url"].as_str()?;
        let rest = url.split_once("://")?.1;
        let (authority, path) = rest.split_once('/')?;
        let number = link["number"].as_u64()?.to_string();
        // Compared without regard to case below, in every build.
        let repository = link["repository"].as_str()?.trim();
        let path = path.trim_end_matches('/');
        let named = [
            format!("{repository}/pull/{number}"),
            format!("{repository}/pull-requests/{number}"),
            format!("{repository}/-/merge_requests/{number}"),
        ];
        named
            .iter()
            .any(|form| path.eq_ignore_ascii_case(form))
            .then_some(authority)
    });
    authority.unwrap_or(host).trim().to_lowercase()
}

fn is_provider_native_subagent(row: &Value) -> bool {
    row["lineage"]["relationshipToParent"] == "subagent" && row["creationSource"] == "provider"
}

fn live_question_request_ids(projection: &Value) -> Vec<Value> {
    let turns = projection["providerTurns"].as_array();
    let running_turn = |turn_id: &str| {
        turns.is_some_and(|turns| {
            turns
                .iter()
                .any(|t| t["id"].as_str() == Some(turn_id) && t["status"] == "running")
        })
    };
    projection["runtimeRequests"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|req| {
            req["status"] == "pending"
                && req["kind"] == "user_input"
                && req["responseCapability"]["type"] == "live"
                && req["providerTurnId"].as_str().is_some_and(running_turn)
        })
        .map(|req| req["id"].clone())
        .collect()
}

/// The fields a thread list item and a thread read share.
fn thread_summary<S: McpHost>(host: &S, caller: &Caller, thread: &crate::Thread) -> Value {
    let row = thread.shell();
    let projection = thread.projection();
    let runs = runs(&projection);
    let selection = &projection["runs"]
        .as_array()
        .and_then(|r| r.last())
        .map(|run| run["modelSelection"].clone())
        .filter(|s| s.is_object())
        .unwrap_or_else(|| row["modelSelection"].clone());
    let instance = row["providerInstanceId"]
        .as_str()
        .or(selection["instanceId"].as_str())
        .unwrap_or("codex");
    let pull_requests = thread_pull_requests(&row["pullRequests"]);
    let mut out = json!({
        "threadId": thread.id,
        "projectId": thread.project_id,
        "title": thread.title,
        "link": thread_link(host, caller, &thread.id, &thread.title),
        "createdBy": row["createdBy"].as_str().unwrap_or("user"),
        "creationSource": row["creationSource"].as_str().unwrap_or("web"),
        "status": thread_status(&runs),
        "latestRunId": latest(&runs).map(|run| run["id"].clone()),
        "providerInstanceId": instance,
        "model": selection["model"].as_str().unwrap_or("default"),
        "runtimeMode": row["runtimeMode"].as_str().unwrap_or("full-access"),
        "interactionMode": row["interactionMode"].as_str().unwrap_or("default"),
        "linkedPullRequest": null,
        "pullRequests": pull_requests.0,
        "pullRequestCount": pull_requests.1,
        "openPullRequestCount": pull_requests.2,
        "settled": thread.settled,
        "settledAt": row["settledAt"],
        "snoozed": snoozed(&row),
        "snoozedUntil": row["snoozedUntil"],
        "pinned": thread.pinned,
        // A thread blocked in a wait on another thread or a task, so an agent
        // can see it before waiting on that thread in turn.
        "blockedOnThreadWait": crate::projection_shell::thread_blocked_on_wait(&thread.full_projection()),
        // This server runs no background tasks for a thread.
        "pendingBackgroundTasks": [],
        "waitingForInput": !row["pendingRuntimeRequest"].is_null(),
        "parentThreadId": row["lineage"]["parentThreadId"],
        "relationshipToParent": row["lineage"]["relationshipToParent"],
        "itemCount": projection["visibleTurnItems"].as_array().map_or(0, Vec::len),
        "createdAt": row["createdAt"],
        "updatedAt": row["updatedAt"],
    });
    if host.thread_groups_enabled() && row["group"].is_object() {
        out["group"] = row["group"].clone();
    }
    if is_provider_native_subagent(&row) {
        out["readOnly"] = json!(true);
    }
    if let Some(from) = row.get("delegatedFrom").filter(|v| v.is_object()) {
        out["delegatedFrom"] = from.clone();
    }
    out
}

/// `threadNotFound` for a thread a read names: where it is no longer, and
/// where else to look when this caller may use linked environments.
fn no_longer_available<S: McpHost>(host: &S, caller: &Caller, id: &str) -> Refusal {
    let links = if host.linked_environments_enabled() && !caller.granted.peer_link {
        " Thread ids belong to one environment: for a thread on a linked one, find it with `t3_environment_links` and pass its `environmentId` to a tool that takes one."
    } else {
        ""
    };
    failure(
        "thread_not_found",
        format!("Thread {id} is no longer available.{links}"),
    )
}

/// A project as the project tools return it: the reference leaves
/// `hasCustomTitle` out until a title is chosen, and shows the actions saved
/// in Settings (#39676).
fn project_out<S: McpHost>(host: &S, row: &Value) -> Value {
    let mut out = host.project_row(row);
    if out.is_object() {
        out["scripts"] = project_scripts(&host.settings(), &out);
    }
    if out["hasCustomTitle"] == false {
        if let Some(object) = out.as_object_mut() {
            object.remove("hasCustomTitle");
        }
    }
    out
}

/// `resolveProjectScripts`: the actions new threads of `project` use.
fn project_scripts(settings: &Value, project: &Value) -> Value {
    let id = project["id"].as_str().unwrap_or_default();
    let defaults = || match &settings["defaultProjectScripts"] {
        scripts @ Value::Array(_) => scripts.clone(),
        _ => json!([]),
    };
    let overridden = &settings["projectSettingsOverrides"][id]["defaultProjectScripts"];
    if overridden.is_array() {
        return overridden.clone();
    }
    if settings["projectSettingsFolded"] == true {
        return defaults();
    }
    match settings["projectScriptOverrides"].get(id) {
        Some(Value::Null) => defaults(),
        Some(legacy @ Value::Array(_)) => legacy.clone(),
        _ if project["scripts"].as_array().is_some_and(|s| !s.is_empty()) => {
            project["scripts"].clone()
        }
        _ => defaults(),
    }
}

fn thread_not_found() -> Refusal {
    failure("thread_not_found", "The thread was not found.")
}

/// A live thread from the store, or the failure an agent hears.
fn find_thread<'a>(store: &'a crate::store::Store, id: &str) -> Result<&'a crate::Thread, Refusal> {
    store
        .threads
        .get(id)
        .filter(|t| t.stored_row()["deletedAt"].is_null())
        .ok_or_else(thread_not_found)
}

pub(super) async fn call<S: McpHost>(
    host: &Arc<S>,
    caller: &Caller,
    name: &str,
    args: &Value,
) -> Outcome {
    // No call keeps more than a bounded number of threads it read whole: one
    // that reads more (a bug: a tool should read what it answers about) has
    // them released as it returns, so a single call cannot hold the whole
    // database in memory until the idle sweep.
    crate::projection_eviction::bounded_reads(
        host.control_state(),
        name,
        Box::pin(call_tool(host, caller, name, args)),
    )
    .await
}

async fn call_tool<S: McpHost>(
    host: &Arc<S>,
    caller: &Caller,
    name: &str,
    args: &Value,
) -> Outcome {
    if !args.is_object() && !args.is_null() {
        return Err(invalid_arguments());
    }
    if let Some((_, unions)) = CHECKED.iter().find(|(tool, _)| *tool == name) {
        match arguments::check(name, args, unions) {
            // An image tool answers a parameter failure as its own failure.
            Err(Refusal::Rpc(_, message)) if name == "device_screenshot" => {
                return Ok(html::image_failure_in("AiError", "screenshot", message))
            }
            Err(Refusal::Rpc(_, message)) if name == "html_preview" => {
                return Ok(html::image_failure(
                    "AiError",
                    format!("Toolkit.html_preview.handle: {message}"),
                ))
            }
            other => other?,
        }
    }
    match name {
        "t3_project_list" => project_list(&**host, caller, args).await,
        "t3_project_read" => project_read(&**host, args).await,
        "t3_project_create" => project_create(host, caller, args).await,
        "t3_environment_read" => Ok(environment_read(&**host, host.environment_machine().await)),
        "orchestrator_capabilities" => {
            let cwd = caller_workspace(&**host, caller).await;
            if let Some(folder) = &cwd {
                let fresh = arg_bool(args, "refresh")?.unwrap_or(false);
                let ids = capability_scans(&host.providers(), folder, fresh);
                if !ids.is_empty() {
                    host.scan_workspace(folder.clone(), ids, fresh).await;
                }
            }
            Ok(capabilities(&**host, caller, args, cwd.as_deref()))
        }
        "t3_thread_list" => thread_list(&**host, caller, args).await,
        "t3_thread_read" => thread_read(&**host, caller, args).await,
        "t3_thread_launch" => thread_launch(host, caller, args).await,
        "t3_thread_handoff" => handoff::thread_handoff(host, caller, args).await,
        "t3_thread_import" => handoff::thread_import(host, caller, args).await,
        "t3_thread_send" => thread_send(host, caller, args).await,
        "t3_thread_wait" => thread_wait(&**host, caller, args).await,
        "t3_thread_interrupt" => thread_interrupt(host, caller, args).await,
        "t3_thread_force_stop" => thread_force_stop(host, caller, args).await,
        "t3_thread_update" => threads::update(host, caller, args).await,
        "t3_thread_organize" => threads::organize(host, caller, args).await,
        "t3_thread_group" => threads::group(host, caller, args).await,
        "t3_thread_configure" => threads::configure(host, caller, args).await,
        "t3_thread_transfer" => threads::transfer(host, caller, args).await,
        "t3_queue" => threads::queue(host, caller, args).await,
        "t3_submit_output" => threads::submit_output(host, caller, args).await,
        "t3_feedback" => threads::feedback(host, caller, args).await,
        "t3_pending_request" => threads::pending_request(host, caller, args).await,
        "t3_workflow_stop" => threads::workflow_stop(host, caller, args).await,
        "t3_workflow" => workflow(host, caller, args).await,
        "t3_environment_links" => environment_links(host, caller).await,
        "t3_environment_link" => environment_link(host, caller, args).await,
        "t3_environment_unlink" => environment_unlink(host, caller, args).await,
        "t3_thread_search" => threads::search(host, caller, args).await,
        "t3_project_update" => projects::update(host, caller, args).await,
        "t3_project_delete" => projects::delete(host, caller, args).await,
        "t3_project_clone" => projects::clone(host, caller, args).await,
        "t3_environment_preferences_update" => {
            projects::preferences_update(host, caller, args).await
        }
        "t3_mcp_servers_read" => mcp_servers::read(host, args).await,
        "t3_mcp_server_update" => mcp_servers::update(host, caller, args).await,
        "t3_worktree_list" => projects::worktree_list(host, caller, args).await,
        "t3_theme_read" => theme::read(host, args).await,
        "t3_theme_set" => theme::set(host, caller, args).await,
        "tool_search" => {
            let forge = thread_has_forge(&**host, &caller.granted).await;
            session::tool_search(&**host, caller, args, caller.tool_exposure, forge)
        }
        "send_to_user" => session::send_to_user(&**host, caller, args).await,
        "t3_background_wait" => session::background_wait(&**host, caller, args).await,

        "t3_widget_set" | "t3_widget_list" | "t3_widget_delete" => {
            let op = name.trim_start_matches("t3_widget_");
            if op != "list" {
                threads::writing_caller(&**host, caller).await?;
                assert_not_linked(caller, "change this environment's Home Screen widgets")?;
            }
            let args = widgets::decode(name, args)?;
            host.home_widget(
                op.to_owned(),
                args,
                caller.thread.as_ref().map(|t| t.id.clone()),
            )
            .await
            .map_err(|message| failure("invalid_request", message))
        }
        "list_scheduled_tasks" => list_scheduled_tasks(&**host, caller, args).await,
        "schedule_task" => schedule_task(host, caller, args).await,
        "delete_scheduled_task" => delete_scheduled_task(&**host, caller, args).await,
        "run_scheduled_task_now" => run_scheduled_task_now(host, caller, args).await,

        "delegate_task" => delegation::delegate_task(host, caller, args).await,
        "task_status" => delegation::task_status(host, caller, args).await,
        "task_cancel" => delegation::task_cancel(host, caller, args).await,
        "create_threads" => delegation::create_threads(host, caller, args).await,
        "request_secret" => secrets::request_secret(host, caller, args).await,
        "t3_attachment_prepare_upload" => attachments::prepare_upload(host, caller, args).await,
        "t3_attachment_discard" => attachments::discard(host, caller, args).await,
        "t3_thread_send_attachments" => attachments::send(host, caller, args).await,
        "html_preview" => html::preview(host, caller, args).await,
        "html_render" => html::render(host, caller, args).await,
        "link_pull_request"
        | "link_pull_requests"
        | "unlink_pull_request"
        | "unlink_pull_requests"
        | "list_thread_pull_requests"
        | "watch_pull_request"
        | "unwatch_pull_request"
        | "write_pull_request_guides"
        | "read_pull_request_guide"
        | "pull_request_list"
        | "pull_request_read"
        | "ci_logs"
        | "ci_rerun"
        | "pull_request_create"
        | "pull_request_update"
        | "pull_request_merge"
        | "pull_request_review"
        | "pull_request_respond" => pull_requests::call(host, caller, name, args).await,
        "list_issues" | "read_issue" | "create_issue" | "comment_on_issue" | "set_issue_state"
        | "link_issue" | "unlink_issue" | "list_thread_issues" => {
            issues::call(host, caller, name, args).await
        }
        "t3_worktree_status" => agent_tools::worktree_status(host, caller).await,
        "t3_worktree_handoff" => agent_tools::worktree_handoff(host, caller, args).await,
        "preview_evaluate" => agent_tools::preview_automation(host, caller, "evaluate", args).await,
        "preview_resize" => agent_tools::preview_automation(host, caller, "resize", args).await,
        "preview_open" => agent_tools::preview_automation(host, caller, "open", args).await,
        "preview_navigate" => agent_tools::preview_automation(host, caller, "navigate", args).await,
        "preview_snapshot" => agent_tools::preview_automation(host, caller, "snapshot", args).await,
        "preview_status" => agent_tools::preview_automation(host, caller, "status", args).await,
        "preview_dialog" => agent_tools::preview_automation(host, caller, "dialog", args).await,
        "preview_recording_start" => {
            let mut result =
                agent_tools::preview_automation(host, caller, "recordingStart", args).await?;
            if let Some(obj) = result.as_object_mut() {
                obj.insert("maxSizeBytes".to_owned(), json!(52_428_800));
            }
            Ok(result)
        }
        "preview_recording_stop" => agent_tools::preview_recording_stop(host, caller, args).await,
        "preview_act" => agent_tools::preview_automation(host, caller, "act", args).await,
        "preview_wait_for" => agent_tools::preview_automation(host, caller, "waitFor", args).await,
        "preview_set_appearance" => {
            agent_tools::preview_automation(host, caller, "setColorScheme", args).await
        }
        "t3_preview_list" => agent_tools::preview_list(host, caller, args).await,
        "t3_preview_close" => agent_tools::preview_close(host, caller, args).await,
        "device_list" => devices::list(host, caller, args).await,
        "device_close" => devices::close(host, caller, args).await,
        "device_open" => devices::open(host, caller, args).await,
        "device_screenshot" => devices::screenshot(host, caller, args).await,
        _ => Err(Refusal::Rpc(-32602, format!("Tool '{name}' not found"))),
    }
}

async fn list_scheduled_tasks<S: McpHost>(host: &S, caller: &Caller, args: &Value) -> Outcome {
    let project = args["projectId"].as_str().or_else(|| {
        caller
            .thread
            .as_ref()
            .map(|thread| thread.project_id.as_str())
    });
    let id = args.get("scheduledTaskId").and_then(Value::as_str);
    let tasks = host
        .control_state()
        .scheduled_task_list()
        .await
        .map_err(|_| {
            failure(
                "orchestration_error",
                "Could not list scheduled tasks: Could not list schedule tasks.",
            )
        })?;
    let summaries: Vec<_> = tasks
        .iter()
        .filter(|task| project.is_none_or(|p| task["projectId"] == p))
        .filter(|task| id.is_none_or(|id| task["id"] == id))
        .map(|task| {
            let mut summary = scheduled_task_summary(task);
            if id.is_none() {
                if let Some(obj) = summary.as_object_mut() {
                    obj.shift_remove("prompt");
                }
            }
            summary
        })
        .collect();
    Ok(json!({"tasks": summaries}))
}

fn scheduled_run_status(task: &Value) -> Value {
    if task["lastRunStatus"] == "succeeded"
        && (task["lastRunQueued"] == true || task["lastRunInProgress"] == true)
    {
        json!("running")
    } else {
        task["lastRunStatus"].clone()
    }
}

fn scheduled_task_summary(task: &Value) -> Value {
    let mut summary = json!({
        "scheduledTaskId": task["id"], "title": task["title"], "prompt": task["prompt"],
        "enabled": task["enabled"], "projectId": task["projectId"], "boundThreadId": task["threadId"],
        "freshSession": task["threadMode"] == "fresh_session",
        "sendMode": if task["threadMode"] == "continue" && task["sendMode"] == "auto" {"auto"} else {"queue"},
        "schedule": task["schedule"],
        "nextRunAt": task["nextRunAt"], "lastRunStatus": scheduled_run_status(task)
    });
    if task["lastRunQueued"] == true {
        summary["lastRunQueued"] = json!(true);
    }
    if let Some(has_secret) = task["webhook"]["hasSecret"].as_bool() {
        summary["webhookSignature"] = json!(if has_secret { "set" } else { "none" });
    }
    if let Some(message) = task.get("blockedByPolicy") {
        summary["blockedByPolicy"] = message.clone();
    }
    summary
}

#[cfg(feature = "native")]
use crate::scheduled_tasks::next_run_at as scheduled_task_next_run;

#[cfg(not(feature = "native"))]
fn scheduled_task_next_run(schedule: &Value, now_ms: i64) -> Option<String> {
    match schedule["type"].as_str() {
        Some("interval") => schedule["everyMs"]
            .as_i64()
            .map(|every| crate::auth_service::iso(now_ms.saturating_add(every.max(60_000)))),
        Some("once") => schedule["runAt"].as_str().and_then(|run_at| {
            time::OffsetDateTime::parse(run_at, &time::format_description::well_known::Rfc3339)
                .ok()
                .filter(|at| at.unix_timestamp_nanos() / 1_000_000 > now_ms as i128)
                .map(|_| run_at.to_owned())
        }),
        Some("fixed_time") => {
            let time = schedule["timeOfDay"].as_str()?.trim();
            let (hour, minute) = time.split_once(':')?;
            let hour: u8 = hour.parse().ok()?;
            let minute: u8 = minute.parse().ok()?;
            if hour > 23 || minute > 59 {
                return None;
            }
            let now =
                time::OffsetDateTime::from_unix_timestamp_nanos(now_ms as i128 * 1_000_000).ok()?;
            let weekdays = schedule["weekdays"].as_array();
            for offset in -1..=7 {
                let date = now.date().checked_add(time::Duration::days(offset))?;
                let weekday = date.weekday().number_days_from_sunday() as i64;
                if weekdays
                    .is_some_and(|days| !days.iter().any(|day| day.as_i64() == Some(weekday)))
                {
                    continue;
                }
                let candidate =
                    time::PrimitiveDateTime::new(date, time::Time::from_hms(hour, minute, 0).ok()?)
                        .assume_utc();
                if candidate <= now {
                    continue;
                }
                return Some(crate::auth_service::iso(
                    candidate.unix_timestamp_nanos() as i64 / 1_000_000,
                ));
            }
            None
        }
        _ => None,
    }
}

/// `t3_workflow` (`McpToolAccess.either`): its reads check nothing, its
/// changes and hook paths require the broadest modes the environment allows.
async fn workflow<S: McpHost>(host: &Arc<S>, caller: &Caller, args: &Value) -> Outcome {
    const READS: [&str; 4] = ["list", "read", "questions", "store"];
    if !args["action"]
        .as_str()
        .is_some_and(|action| READS.contains(&action))
    {
        threads::writing_caller(&**host, caller).await?;
        let action = "start or change workflow runs, or read hook paths";
        assert_not_linked(caller, action)?;
        let broadest = host.runtime_mode_ceiling().unwrap_or("full-access");
        let (runtime, interaction) = caller.limits();
        if rank(runtime) < rank(broadest) || interaction != "default" {
            return Err(failure("capability_denied", format!(
                "Only a caller with {broadest}/default access can {action}, because that work picks its own modes. This caller is limited to {runtime}/{interaction}."
            )));
        }
    }
    host.workflow_tool(args.clone(), caller.granted.label.clone())
        .await
        .map_err(|(code, message)| match code {
            "invalid_arguments" => Refusal::Rpc(
                -32602,
                format!("Invalid parameters for tool 't3_workflow': {message}"),
            ),
            _ => failure(code, message),
        })
}

/// `OrchestratorMcpService.scheduleTask`: a new task, saved as the client's
/// `scheduledTasks.upsert` saves one (so a webhook task gets its URL token and
/// signing secret, a `secretRef` spent for it), bound to the caller's thread in
/// its own project, at the caller's modes.
async fn create_scheduled_task<S: McpHost>(
    host: &Arc<S>,
    caller: &Caller,
    args: &Value,
) -> Outcome {
    let (Some(prompt), Some(schedule)) = (
        args["prompt"].as_str(),
        args.get("schedule").filter(|value| value.is_object()),
    ) else {
        return Err(failure(
            "invalid_request",
            "A new scheduled task needs `prompt` and `schedule`.",
        ));
    };
    let project = args["projectId"]
        .as_str()
        .or_else(|| {
            caller
                .thread
                .as_ref()
                .map(|thread| thread.project_id.as_str())
        })
        .ok_or_else(|| {
            failure(
                "invalid_request",
                "projectId is required outside a project thread.",
            )
        })?;
    let own_project = caller
        .thread
        .as_ref()
        .is_some_and(|thread| thread.project_id == project);
    let bind = args["bindToCurrentThread"].as_bool().unwrap_or(own_project);
    if bind && !own_project {
        return Err(failure(
            "invalid_request",
            if caller.thread.is_none() {
                "bindToCurrentThread needs an agent running inside a T3 thread."
            } else {
                "bindToCurrentThread binds to this thread, which belongs to a different project."
            },
        ));
    }
    // The first line, at most 80 UTF-16 units, never ending on a lone high surrogate.
    let mut units: Vec<u16> = prompt
        .lines()
        .next()
        .unwrap_or_default()
        .trim()
        .encode_utf16()
        .take(80)
        .collect();
    if units
        .last()
        .is_some_and(|unit| (0xD800..0xDC00).contains(unit))
    {
        units.pop();
    }
    let derived = String::from_utf16_lossy(&units);
    let title = args["title"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or(if derived.is_empty() {
            "Scheduled task".to_owned()
        } else {
            derived
        });
    let (runtime, interaction) = caller.limits();
    let thread_id = bind
        .then(|| caller.thread.as_ref().map(|thread| thread.id.clone()))
        .flatten();
    let mut input = json!({
        "title": title,
        "prompt": prompt,
        "enabled": args["enabled"].as_bool().unwrap_or(true),
        "schedule": schedule,
        "projectId": project,
        "threadId": thread_id,
        "threadMode": if args["freshSession"] == true { "fresh_session" } else if bind { "continue" } else { "new_thread" },
        "workspaceStrategy": {"type": "root"},
        "modelSelection": caller.thread.as_ref().map(|thread| json!({"instanceId": thread.provider_instance_id, "model": thread.model})).unwrap_or(json!({"instanceId": "codex", "model": ""})),
        "runtimeMode": runtime,
        "interactionMode": interaction,
        "createdBy": "agent",
        "creationSource": "mcp",
    });
    if let Some(thread) = &caller.thread {
        input["createdFrom"] = json!({"threadId":thread.id});
    }
    if let Some(mode) = args.get("sendMode") {
        input["sendMode"] = mode.clone();
    }
    if let Some(key) = args["clientRequestId"].as_str() {
        input["commandId"] = json!(delegation::stable_command_id(caller, "schedule-task", key));
    }
    let task = host.scheduled_task_save(input).await.map_err(|message| {
        failure(
            "orchestration_error",
            format!("Could not schedule task: {message}"),
        )
    })?;
    Ok(scheduled_task_summary(&task))
}

async fn schedule_task<S: McpHost>(host: &Arc<S>, caller: &Caller, args: &Value) -> Outcome {
    caller.refuse_read_only()?;
    if args.get("scheduledTaskId").is_none() {
        return create_scheduled_task(host, caller, args).await;
    }
    let project = args["projectId"]
        .as_str()
        .or_else(|| {
            caller
                .thread
                .as_ref()
                .map(|thread| thread.project_id.as_str())
        })
        .ok_or_else(|| {
            failure(
                "invalid_request",
                "projectId is required outside a project thread.",
            )
        })?;
    let prompt = args["prompt"]
        .as_str()
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(invalid_arguments)?;
    let schedule = args
        .get("schedule")
        .filter(|value| value.is_object())
        .cloned()
        .ok_or_else(invalid_arguments)?;
    let now = crate::auth_service::now();
    let id = args["scheduledTaskId"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| format!("scheduled-task:{}", uuid::Uuid::new_v4()));
    let title = args["title"]
        .as_str()
        .filter(|text| !text.trim().is_empty())
        .unwrap_or_else(|| prompt.lines().next().unwrap_or("Scheduled task"));
    let enabled = args["enabled"].as_bool().unwrap_or(true);
    let thread_id = args["bindToCurrentThread"]
        .as_bool()
        .unwrap_or(
            caller
                .thread
                .as_ref()
                .is_some_and(|thread| thread.project_id == project),
        )
        .then(|| caller.thread.as_ref().map(|thread| thread.id.clone()))
        .flatten();
    let next = scheduled_task_next_run(&schedule, now);
    let mut task = json!({"id":id,"title":title,"prompt":prompt,"enabled":enabled,"schedule":schedule,"projectId":project,"threadId":thread_id,
        "threadMode":if args["freshSession"] == true {"fresh_session"} else if thread_id.is_some() {"continue"} else {"new_thread"},
        "workspaceStrategy":{"type":"root"},"modelSelection":caller.thread.as_ref().map(|thread| json!({"instanceId":thread.provider_instance_id,"model":thread.model})).unwrap_or(json!({"instanceId":"codex","model":""})),
        "runtimeMode":caller.thread.as_ref().map(|thread| thread.runtime_mode.clone()).unwrap_or_else(|| "approval-required".into()),"interactionMode":"default",
        "createdBy":"agent","creationSource":"mcp","createdAt":crate::auth_service::iso(now),"updatedAt":crate::auth_service::iso(now),
        "nextRunAt":if enabled {next} else {None::<String>},"lastRunAt":null,"lastRunStatus":"never","lastRunError":null,"runCount":0});
    if let Some(thread) = &caller.thread {
        task["createdFrom"] = json!({"threadId":thread.id});
    }
    if let Some(mode) = args.get("sendMode") {
        task["sendMode"] = mode.clone();
    }
    host.control_state()
        .scheduled_task_upsert(task.clone())
        .await
        .map_err(|_| failure("orchestration_error", "Could not schedule task."))?;
    Ok(scheduled_task_summary(&task))
}

async fn delete_scheduled_task<S: McpHost>(host: &S, caller: &Caller, args: &Value) -> Outcome {
    caller.refuse_read_only()?;
    let id = args["scheduledTaskId"]
        .as_str()
        .ok_or_else(invalid_arguments)?;
    if !host
        .control_state()
        .scheduled_task_delete(id)
        .await
        .map_err(|_| failure("orchestration_error", "Could not delete scheduled task."))?
    {
        return Err(failure("not_found", "Schedule task not found."));
    }
    Ok(json!({"scheduledTaskId":id,"deleted":true}))
}

async fn run_scheduled_task_now<S: McpHost>(
    host: &Arc<S>,
    caller: &Caller,
    args: &Value,
) -> Outcome {
    caller.refuse_read_only()?;
    let id = args["taskId"].as_str().ok_or_else(invalid_arguments)?;
    let task = host
        .control_state()
        .scheduled_task_list()
        .await
        .map_err(|_| failure("orchestration_error", "Could not run scheduled task."))?
        .into_iter()
        .find(|task| task["id"] == id)
        .ok_or_else(|| failure("not_found", "Schedule task not found."))?;
    if task["schedule"]["type"] == "webhook" {
        return Err(failure(
            "invalid_request",
            "Webhook tasks run when their URL receives a request.",
        ));
    }
    let task = host
        .run_scheduled_task_now(id.to_owned())
        .await
        .map_err(|error| failure("orchestration_error", dispatch_message(&error)))?;
    let mut result = json!({
        "taskId":id,
        "threadId":task["threadId"],
        "lastRunStatus":scheduled_run_status(&task),
        "lastRunError":task["lastRunError"],
        "runCount":task["runCount"],
        "nextRunAt":task["nextRunAt"]
    });
    if let Some(thread_id) = task["threadId"].as_str() {
        if task["lastRunQueued"] == true {
            result["lastRunQueued"] = json!(true);
        }
        // The reference links the task's thread without a title.
        result["link"] = thread_link(&**host, caller, thread_id, "").into();
    }
    Ok(result)
}

/// An in-thread agent needs a locator, not the full preferences returned to CLI clients.
fn agent_project_row(project: &Value) -> Value {
    let mut row = json!({"id":project["id"],"title":project["title"],"workspaceRoot":project["workspaceRoot"]});
    if !project["repositoryIdentity"].is_null() {
        row["repositoryIdentity"] =
            json!({"canonicalKey":project["repositoryIdentity"]["canonicalKey"]});
    }
    if project["trackedFolders"]
        .as_array()
        .is_some_and(|folders| !folders.is_empty())
    {
        row["trackedFolders"] = project["trackedFolders"].clone();
    }
    for key in ["pinnedAt", "archivedAt"] {
        if !project[key].is_null() {
            row[key] = project[key].clone();
        }
    }
    row
}

async fn project_list<S: McpHost>(host: &S, caller: &Caller, a: &Value) -> Outcome {
    if a.get("cursor").is_some_and(|n| !n.is_u64())
        || a.get("limit")
            .is_some_and(|n| n.as_u64().is_none_or(|n| n == 0))
    {
        return Err(invalid_arguments());
    }
    let cursor = a["cursor"].as_u64().unwrap_or(0) as usize;
    let limit = a["limit"].as_u64().unwrap_or(20) as usize;
    let store = host.control_state().store.read().await;
    let rows = store
        .project_rows
        .values()
        .filter(|r| r["deletedAt"].is_null())
        .collect::<Vec<_>>();
    let end = cursor.saturating_add(limit);
    Ok(json!({
        "projects": rows.iter().skip(cursor).take(limit).map(|row| if caller.thread.is_some() { agent_project_row(&host.project_row(row)) } else { project_out(host,row) }).collect::<Vec<_>>(),
        "nextCursor": (end < rows.len()).then_some(end)
    }))
}

async fn project_read<S: McpHost>(host: &S, a: &Value) -> Outcome {
    let store = host.control_state().store.read().await;
    a["projectId"]
        .as_str()
        .and_then(|id| store.project_rows.get(id))
        .filter(|r| r["deletedAt"].is_null())
        .map(|row| project_out(host, row))
        .ok_or_else(|| failure("invalid_request", "The project was not found."))
}

async fn project_create<S: McpHost>(host: &Arc<S>, caller: &Caller, a: &Value) -> Outcome {
    // Linked work may bring the repository it works in.
    writes_environment(caller, None)?;
    let title = required(a, "title")?.trim();
    if title.is_empty() {
        return Err(invalid_arguments());
    }
    let id = crate::platform::uuid_v4().to_string();
    let mut command = json!({
        "type": "project.create",
        "commandId": format!("mcp:{}", crate::platform::uuid_v4()),
        "projectId": id,
        "title": title,
    });
    for key in [
        "workspaceRoot",
        "createWorkspaceRootIfMissing",
        "defaultModelSelection",
        "scripts",
    ] {
        if let Some(value) = a.get(key).filter(|v| !v.is_null()) {
            command[key] = value.clone();
        }
    }
    if command.get("workspaceRoot").is_none() {
        // Started from its title: a new repository, as the reference makes one.
        if [
            "scripts",
            "createWorkspaceRootIfMissing",
            "defaultModelSelection",
        ]
        .iter()
        .any(|key| command.get(*key).is_some())
        {
            return Err(failure(
                "invalid_request",
                "A project started from its title takes only a title; set scripts or defaultModelSelection afterwards with t3_project_update.",
            ));
        }
        let created = host
            .create_named_project(title.to_owned())
            .await
            .map_err(|error| {
                failure(
                    "orchestration_error",
                    error["message"]
                        .as_str()
                        .unwrap_or("Failed to create the project.")
                        .to_owned(),
                )
            })?;
        let store = host.control_state().store.read().await;
        let mut project = created["projectId"]
            .as_str()
            .and_then(|id| store.project_rows.get(id))
            .map(|row| project_out(&**host, row))
            .ok_or_else(|| failure("orchestration_error", "The project was not recorded."))?;
        if let Some(error) = created.get("commitError").filter(|e| e.is_string()) {
            project["commitError"] = error.clone();
        }
        return Ok(project);
    }
    match host.mutate_project(command).await {
        Ok(row) => Ok(project_out(&**host, &row)),
        Err(error) => Err(failure(
            "orchestration_error",
            error["message"]
                .as_str()
                .unwrap_or("Failed to mutate project.")
                .to_owned(),
        )),
    }
}

fn environment_read<S: McpHost>(host: &S, machine: Value) -> Value {
    let descriptor = host.descriptor();
    json!({
        "environmentId": descriptor["environmentId"],
        "label": descriptor["label"],
        "serverVersion": descriptor["serverVersion"],
        "platform": descriptor["platform"],
        "preferences": projects::preferences(&host.settings()),
        "machine": machine,
    })
}

/// Providers as `orchestrator_capabilities` lists them.
/// How many of a provider's current models a catalogue lists (`LISTED_MODEL_LIMIT`).
const LISTED_MODEL_LIMIT: usize = 8;
/// Drivers whose whole current catalogue is listed (`FULL_CATALOG_DRIVERS`).
const FULL_CATALOG_DRIVERS: [&str; 4] = ["codex", "claudeAgent", "muse", "grok"];

/// `listCapabilityModels`: the models a provider's catalogue entry lists, and
/// how many it leaves out.
fn capability_models(
    provider: &Value,
    preferences: &Value,
    search_terms: &[String],
    pinned: impl Fn(&Value) -> bool,
) -> (Vec<Value>, usize) {
    let order: Vec<&str> = preferences["modelOrder"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let hidden: Vec<&str> = preferences["hiddenModels"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let rank = |model: &Value| {
        let slug = model["slug"].as_str().unwrap_or_default();
        order.iter().position(|s| *s == slug).unwrap_or(order.len())
    };
    let mut visible: Vec<Value> = provider["models"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| {
            m["isCustom"] == true || !hidden.contains(&m["slug"].as_str().unwrap_or_default())
        })
        .cloned()
        .collect();
    visible.sort_by_key(|m| rank(m));
    let provider_text = format!(
        "{} {} {}",
        provider["instanceId"].as_str().unwrap_or_default(),
        provider["driver"].as_str().unwrap_or_default(),
        provider["displayName"].as_str().unwrap_or_default()
    )
    .to_lowercase();
    // Whole ids like "codex-work" and their parts both name the provider.
    let provider_words: Vec<&str> = provider_text
        .split_whitespace()
        .chain(provider_text.split(|c: char| !c.is_alphanumeric()))
        .filter(|w| !w.is_empty())
        .collect();
    let model_text = |m: &Value| {
        format!(
            "{} {} {}",
            m["slug"].as_str().unwrap_or_default(),
            m["name"].as_str().unwrap_or_default(),
            m["subProvider"].as_str().unwrap_or_default()
        )
        .to_lowercase()
    };
    // Part of a provider word names the provider unless a model matches it.
    let model_terms: Vec<&String> = search_terms
        .iter()
        .filter(|term| {
            !provider_words.contains(&term.as_str())
                && (!provider_text.contains(term.as_str())
                    || visible
                        .iter()
                        .any(|m| model_text(m).contains(term.as_str())))
        })
        .collect();
    if !model_terms.is_empty() {
        let matches: Vec<Value> = visible
            .iter()
            .filter(|m| {
                let text = model_text(m);
                model_terms.iter().all(|term| text.contains(term.as_str()))
            })
            .cloned()
            .collect();
        let listed: Vec<Value> = matches.iter().take(LISTED_MODEL_LIMIT).cloned().collect();
        let omitted = matches.len() - listed.len();
        return (listed, omitted);
    }
    let current: Vec<&Value> = visible.iter().filter(|m| m["isLegacy"] != true).collect();
    let full = FULL_CATALOG_DRIVERS.contains(&provider["driver"].as_str().unwrap_or_default());
    let shown: Vec<&Value> = if full {
        current
    } else {
        current.into_iter().take(LISTED_MODEL_LIMIT).collect()
    };
    let listed: Vec<Value> = visible
        .iter()
        .filter(|m| pinned(m) || shown.iter().any(|s| s["slug"] == m["slug"]))
        .cloned()
        .collect();
    let omitted = visible.len() - listed.len();
    (listed, omitted)
}

/// `capabilityModelOption`: an option a model takes, its values and default.
fn capability_option(descriptor: &Value) -> Value {
    let boolean = descriptor["type"] == "boolean";
    let values = if boolean {
        json!([false, true])
    } else {
        json!(descriptor["options"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|o| !descriptor["promptInjectedValues"]
                .as_array()
                .is_some_and(|values| values.contains(&o["id"])))
            .map(|o| o["id"].clone())
            .collect::<Vec<_>>())
    };
    let mut option = json!({"id": descriptor["id"], "values": values});
    // `getProviderOptionCurrentValue` with no selection: a boolean's current
    // value, else a non-empty current value, else the default choice.
    let current = &descriptor["currentValue"];
    let default = if boolean || current.as_str().is_some_and(|v| !v.is_empty()) {
        current.clone()
    } else {
        descriptor["options"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|o| o["isDefault"] == true)
            .map_or(Value::Null, |o| o["id"].clone())
    };
    if !default.is_null() {
        option["default"] = default;
    }
    option
}

/// The reference's modelsOnly scan skips providers whose folder scan only
/// lists skills or slash commands. A forced refresh scans every enabled one.
fn capability_scans(providers: &Value, cwd: &str, fresh: bool) -> Vec<String> {
    providers
        .as_array()
        .into_iter()
        .flatten()
        .filter(|p| p["enabled"] == true)
        .filter(|p| {
            fresh
                || (matches!(p["driver"].as_str(), Some("opencode" | "githubCopilot"))
                    && workspace_snapshot(p, cwd).is_none())
        })
        .filter_map(|p| p["instanceId"].as_str().map(str::to_owned))
        .collect()
}

fn workspace_snapshot<'a>(provider: &'a Value, cwd: &str) -> Option<&'a Value> {
    provider["workspaceSnapshots"]
        .as_array()?
        .iter()
        .find(|snapshot| snapshot["cwd"] == cwd)
}

/// A workspace may list its own models, including an intentionally empty catalogue.
fn workspace_providers(mut providers: Value, cwd: Option<&str>) -> Value {
    if let (Some(all), Some(cwd)) = (providers.as_array_mut(), cwd) {
        for provider in all {
            if let Some(models) =
                workspace_snapshot(provider, cwd).and_then(|s| s["models"].as_array())
            {
                provider["models"] = json!(models);
            }
        }
    }
    providers
}

/// `orchestrator_capabilities`' provider catalogue: every provider instance,
/// what it can run and why not, its models and runtime modes.
fn provider_entries<S: McpHost>(
    host: &S,
    inherited: Option<(&str, &str)>,
    search: Option<&str>,
    cwd: Option<&str>,
) -> Vec<Value> {
    let settings = host.settings();
    let search_terms: Vec<String> = search
        .unwrap_or_default()
        .to_lowercase()
        .split_whitespace()
        .map(str::to_owned)
        .collect();
    workspace_providers(host.providers(), cwd)
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|provider| {
            let id = provider["instanceId"].as_str()?;
            let constraints = delegation::provider_constraints(provider);
            let pinned = |model: &Value| {
                let slug = model["slug"].as_str().unwrap_or_default();
                model["isCustom"] == true
                    || inherited.is_some_and(|(instance, model)| instance == id && model == slug)
                    || settings["favorites"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|f| f["provider"] == id && f["model"] == slug)
            };
            let (listed, omitted) = capability_models(
                provider,
                &settings["providerModelPreferences"][id],
                &search_terms,
                pinned,
            );
            let models: Vec<Value> = listed
                .iter()
                .map(|model| {
                    let slug = model["slug"].as_str().unwrap_or_default();
                    let mut entry = json!({"id": slug});
                    let name = model["name"].as_str().unwrap_or(slug);
                    if name.to_lowercase() != slug.to_lowercase() {
                        entry["label"] = json!(name);
                    }
                    let options: Vec<Value> = model["capabilities"]["optionDescriptors"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(capability_option)
                        .collect();
                    if !options.is_empty() {
                        entry["options"] = json!(options);
                    }
                    entry
                })
                .collect();
            let mut entry = json!({
                "providerInstanceId": id,
                "driverKind": provider["driver"],
                "displayName": provider["displayName"],
                "models": models,
                "canRunChildTask": constraints.is_empty(),
                "canRunCrossProviderChildTask": constraints.is_empty(),
                "constraints": constraints,
            });
            if omitted > 0 {
                entry["omittedModels"] = json!(omitted);
            }
            if provider["supportedRuntimeModes"]
                .as_array()
                .is_some_and(|modes| !modes.is_empty())
            {
                entry["runtimeModes"] = provider["supportedRuntimeModes"].clone();
            }
            Some(entry)
        })
        .collect()
}

/// `parentWorkspaceCwd`: the folder the composer's model picker scans for the
/// calling thread, its worktree or else its project's root.
async fn caller_workspace<S: McpHost>(host: &S, caller: &Caller) -> Option<String> {
    let thread = caller.thread.as_ref()?;
    let store = host.control_state().store.read().await;
    let row = find_thread(&store, &thread.id).ok()?.shell();
    if let Some(worktree) = row["worktreePath"].as_str().filter(|p| !p.is_empty()) {
        return Some(worktree.to_owned());
    }
    store.project_rows.get(&thread.project_id)?["workspaceRoot"]
        .as_str()
        .map(str::to_owned)
}

fn capabilities<S: McpHost>(host: &S, caller: &Caller, a: &Value, cwd: Option<&str>) -> Value {
    json!({
        "parentThreadId": caller.thread.as_ref().map(|t| t.id.clone()),
        "inheritedProviderInstanceId": caller.thread.as_ref().map(|t| t.provider_instance_id.clone()),
        "inheritedModel": caller.thread.as_ref().map(|t| t.model.clone()),
        // Always a list, as the reference gives it: empty with no thread to inherit from.
        "inheritedOptions": caller.thread.as_ref().map_or_else(|| json!([]), |t| t.model_options.clone()),
        "runtimeMode": caller.ceiling().unwrap_or("approval-required"),
        "interactionMode": caller.interaction(),
        "providers": provider_entries(
            host,
            caller
                .thread
                .as_ref()
                .map(|t| (t.provider_instance_id.as_str(), t.model.as_str())),
            a["search"].as_str(),
            cwd,
        ),
        "features": {
            "appOwnedSubagents": true,
            "asyncPolling": true,
            "cancellation": true,
            "batchThreadCreation": true,
            "threadManagement": true,
            "incrementalThreadRead": true,
            "scheduledTasks": true,
            "maxBatchThreads": 20
        }
    })
}

/// Fields `withoutUnset` keeps in the shorter replies to a thread's agent.
fn agent_field_set(value: &Value) -> bool {
    !value.is_null()
        && value != false
        && value != 0
        && value != ""
        && !value.as_array().is_some_and(Vec::is_empty)
}

/// Agents get a short list row. Linked and CLI clients still consume the complete shape.
fn agent_thread_list_row(mut summary: Value, project: Option<&str>) -> Value {
    let Some(fields) = summary.as_object_mut() else {
        return summary;
    };
    fields.retain(|name, value| match name.as_str() {
        "latestRunId" | "settled" | "snoozed" => false,
        "projectId" => value.as_str() != project,
        "interactionMode" => value != "default",
        "linkedPullRequest"
        | "pullRequests"
        | "pullRequestCount"
        | "openPullRequestCount"
        | "pinned"
        | "blockedOnThreadWait"
        | "pendingBackgroundTasks"
        | "waitingForInput"
        | "parentThreadId"
        | "relationshipToParent" => agent_field_set(value),
        _ => true,
    });
    summary
}

async fn thread_list<S: McpHost>(host: &S, caller: &Caller, a: &Value) -> Outcome {
    let all = arg_bool(a, "allProjects")?.unwrap_or(false);
    // Inside a thread, its own project is the default.
    let project =
        arg_str(a, "projectId")?.or(caller.thread.as_ref().map(|t| t.project_id.as_str()));
    let title = arg_str(a, "titleContains")?.map(str::to_lowercase);
    // Subagent threads are listed unless the caller asks not to (`includeSubagents`).
    let subagents = arg_bool(a, "includeSubagents")? != Some(false);
    let settled = arg_bool(a, "settled")?;
    let snoozed_only = arg_bool(a, "snoozed")?;
    let cursor = arg_count(a, "cursor", 0)?.unwrap_or(0) as usize;
    let limit = arg_count(a, "limit", 1)?.map_or(DEFAULT_THREAD_LIST_LIMIT, |n| n as usize);
    let statuses: Option<Vec<String>> = match a.get("statuses") {
        None | Some(Value::Null) => None,
        Some(v) => Some(serde_json::from_value(v.clone()).map_err(|_| invalid_arguments())?),
    }
    .filter(|s: &Vec<String>| !s.is_empty());
    if !all && project.is_none() {
        return Err(failure(
            "invalid_request",
            "Pass projectId, or allProjects: true for every project. This MCP client is not running inside a T3 thread.",
        ));
    }
    let store = host.control_state().store.read().await;
    if let Some(id) = project.filter(|_| !all) {
        if !store
            .project_rows
            .get(id)
            .is_some_and(|r| r["deletedAt"].is_null())
        {
            return Err(failure("invalid_request", "The project was not found."));
        }
    }
    // Filtered, ordered and paged from what each thread holds without its
    // whole projection (its row and its runs); only the page's threads are
    // summarized. Summarizing every thread first read each one whole from the
    // database: on a large one, minutes and many gigabytes, holding the store.
    let mut threads = store
        .threads
        .values()
        .filter(|t| t.stored_row()["deletedAt"].is_null())
        .filter(|t| all || Some(t.project_id.as_str()) == project)
        .filter(|t| settled.is_none_or(|s| t.settled == s))
        .filter(|t| subagents || t.stored_row()["lineage"]["relationshipToParent"] != "subagent")
        .filter(|t| {
            title
                .as_deref()
                .is_none_or(|q| t.title.to_lowercase().contains(q))
        })
        .filter(|t| {
            statuses.as_ref().is_none_or(|s| {
                let status = thread_status(&t.run_records());
                s.iter().any(|wanted| status == wanted.as_str())
            })
        })
        .map(|t| (t, t.shell()))
        .filter(|(_, row)| snoozed_only.is_none_or(|s| snoozed(row) == s))
        .collect::<Vec<_>>();
    // Newest activity first (`listProjectThreads`).
    threads.sort_by(|(a, a_row), (b, b_row)| {
        b_row["updatedAt"]
            .as_str()
            .cmp(&a_row["updatedAt"].as_str())
            .then_with(|| b.id.cmp(&a.id))
    });
    let total = threads.len();
    let page = threads
        .into_iter()
        .skip(cursor)
        .take(limit)
        .map(|(thread, _)| {
            let summary = thread_summary(host, caller, thread);
            if caller.thread.is_some() {
                agent_thread_list_row(summary, if all { None } else { project })
            } else {
                summary
            }
        })
        .collect::<Vec<_>>();
    Ok(json!({
        "projectId": if all { None } else { project },
        "currentThreadId": caller.thread.as_ref().map(|t| t.id.clone()),
        "threads": page,
        "nextCursor": (cursor + limit < total).then_some(cursor + limit),
        "total": total
    }))
}

/// The model a run's latest provider turn ran on (`runExecutedModel`).
fn executed_model(turns: &Value, run: &Value) -> Value {
    turns
        .as_array()
        .into_iter()
        .flatten()
        .filter(|turn| {
            !run["activeAttemptId"].is_null() && turn["runAttemptId"] == run["activeAttemptId"]
        })
        .max_by_key(|turn| turn["ordinal"].as_u64())
        .map_or(Value::Null, |turn| turn["model"].clone())
}

fn item_status(status: &str) -> &'static str {
    match status {
        "idle" => "idle",
        "pending" | "queued" | "preparing" | "starting" => "pending",
        "running" | "in_progress" | "streaming" => "running",
        "waiting" => "waiting",
        "failed" | "error" => "failed",
        "cancelled" => "cancelled",
        "interrupted" => "interrupted",
        _ => "completed",
    }
}

fn read_item(
    thread: &crate::Thread,
    texts: &std::collections::HashMap<String, String>,
    visible: &Value,
    max_chars: usize,
    offset: usize,
) -> Value {
    let item = &visible["item"];
    let message_id = item["messageId"].as_str();
    // A subagent reads as its result, else its progress, else its prompt (`turnItemText`).
    let subagent_text = (item["type"] == "subagent")
        .then(|| {
            ["result", "progress", "prompt"]
                .iter()
                .find_map(|key| item[*key].as_str().map(str::to_owned))
        })
        .flatten();
    // A notification reads as its summary and detail, a line each.
    let notification_text = (item["type"] == "notification")
        .then(|| {
            let parts: Vec<&str> = ["summary", "detail"]
                .iter()
                .filter_map(|key| item[*key].as_str())
                .collect();
            (!parts.is_empty()).then(|| parts.join("\n"))
        })
        .flatten();
    let full = subagent_text
        .or(notification_text)
        .or_else(|| item["text"].as_str().map(str::to_owned))
        .or_else(|| message_id.and_then(|id| texts.get(id).cloned()))
        .or_else(|| item["failure"]["message"].as_str().map(str::to_owned));
    let (text, truncated, next) = match full {
        Some(full) => {
            let chars = full.chars().collect::<Vec<_>>();
            let start = offset.min(chars.len());
            let end = start.saturating_add(max_chars).min(chars.len());
            let truncated = end < chars.len();
            (
                Some(chars[start..end].iter().collect::<String>()),
                truncated,
                truncated.then_some(end),
            )
        }
        None => (None, false, None),
    };
    let (created_by, source) = match item["type"].as_str() {
        Some("user_message") => (item["createdBy"].clone(), item["creationSource"].clone()),
        Some("assistant_message") => (json!("agent"), json!("provider")),
        _ => (Value::Null, Value::Null),
    };
    let mut out = json!({
        "position": visible["position"],
        "visibility": "local",
        "sourceThreadId": thread.id,
        "itemId": item["id"],
        "runId": item["runId"],
        "messageId": message_id,
        "createdBy": created_by,
        "creationSource": source,
        "type": item["type"],
        "status": item_status(item["status"].as_str().unwrap_or("completed")),
        "title": item["title"],
        "text": text,
        "textTruncated": truncated,
        "updatedAt": item["updatedAt"],
    });
    if let Some(next_offset) = next {
        out["nextTextOffset"] = json!(next_offset);
    }
    if item["type"] == "subagent" {
        out["subagentId"] = item["subagentId"].clone();
    }
    // An agent's message names the thread (or link) it came from.
    if item["type"] == "user_message" {
        for key in ["senderThreadId", "linkedSender"] {
            if !item[key].is_null() {
                out[key] = item[key].clone();
            }
        }
    }
    out
}

/// Keep thread details on an initial read and on a forward read that
/// catches up. Older linked and CLI callers always receive the full page.
fn agent_thread_read_page(thread_id: &str, input: &Value, page: &mut Value) {
    let later = input["itemId"].is_string()
        || match input["beforePosition"].as_u64() {
            Some(before) => before < page["thread"]["itemCount"].as_u64().unwrap_or(0),
            None => input["afterPosition"].as_u64().is_some() && page["hasMore"] == true,
        };
    if later {
        if let Some(thread) = page["thread"].as_object_mut() {
            thread.retain(|key, _| matches!(key.as_str(), "threadId" | "title" | "link"));
        }
    }
    for item in page["items"].as_array_mut().into_iter().flatten() {
        let command =
            agent_field_set(&item["commandInput"]) || agent_field_set(&item["commandOutput"]);
        if let Some(fields) = item.as_object_mut() {
            fields.retain(|key, value| match key.as_str() {
                "visibility" => value != "local",
                "sourceThreadId" => value != thread_id,
                "status" => value != "completed",
                "text" => !command,
                "messageId" | "createdBy" | "creationSource" | "title" | "textTruncated" => {
                    agent_field_set(value)
                }
                _ => true,
            });
        }
    }
}

async fn thread_read<S: McpHost>(host: &S, caller: &Caller, a: &Value) -> Outcome {
    let id = required(a, "threadId")?;
    let item_id = arg_str(a, "itemId")?;
    let text_offset = arg_count(a, "textOffset", 0)?.unwrap_or(0) as usize;
    let view = arg_str(a, "view")?.unwrap_or("messages");
    if !matches!(view, "messages" | "activity") {
        return Err(invalid_arguments());
    }
    let after = match a.get("afterPosition") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .filter(|n| *n >= -1)
                .ok_or_else(invalid_arguments)?,
        ),
    };
    let before = arg_count(a, "beforePosition", 0)?;
    let limit =
        arg_count(a, "limit", 1)?.map_or(DEFAULT_THREAD_READ_LIMIT, |n| (n as usize).min(100));
    let explicit_run_limit = arg_count(a, "runLimit", 1)?.map(|n| (n as usize).min(50));
    let max_chars = arg_count(a, "maxCharsPerItem", 1)?
        .map_or(DEFAULT_THREAD_ITEM_MAX_CHARS, |n| (n as usize).min(20_000));
    let store = host.control_state().store.read().await;
    let thread = find_thread(&store, id).map_err(|_| no_longer_available(host, caller, id))?;
    let projection = thread.projection();
    let full_projection = thread.full_projection();
    let row = thread.shell();
    let all_runs = runs(&projection);
    let texts = projection["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| Some((m["id"].as_str()?.to_owned(), m["text"].as_str()?.to_owned())))
        .collect::<std::collections::HashMap<_, _>>();
    let visible = projection["visibleTurnItems"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let shown = |entry: &&Value| {
        view == "activity"
            || matches!(
                entry["item"]["type"].as_str(),
                Some("user_message" | "assistant_message" | "error")
            )
    };
    let timeline = visible.iter().filter(shown).collect::<Vec<_>>();
    let position = |entry: &Value| entry["position"].as_i64().unwrap_or(0);
    // A read without afterPosition gets the newest items, whoever asks; one
    // with afterPosition pages forward from there (`newestFirst`).
    let newest_first = before.is_some() || after.is_none();
    let (page, has_more, has_earlier, offset) = if let Some(item_id) = item_id {
        // An item named by id is read whatever the view shows.
        let found = visible
            .iter()
            .filter(|e| e["item"]["id"] == item_id)
            .collect::<Vec<_>>();
        if found.is_empty() {
            return Err(failure(
                "invalid_request",
                "The item was not found in this thread.",
            ));
        }
        (found, false, false, text_offset)
    } else {
        let after = after.unwrap_or(-1);
        let before = before.map_or(i64::MAX, |n| n as i64);
        let matching = timeline
            .iter()
            .copied()
            .filter(|e| position(e) > after && position(e) < before)
            .collect::<Vec<_>>();
        let page = if newest_first {
            matching[matching.len().saturating_sub(limit)..].to_vec()
        } else {
            matching.iter().copied().take(limit).collect()
        };
        let has_more = if newest_first {
            timeline.last().is_some_and(|e| position(e) >= before)
        } else {
            matching.len() > page.len()
        };
        let start = page.first().map_or(after + 1, |e| position(e));
        let has_earlier = timeline.first().is_some_and(|e| position(e) < start);
        (page, has_more, has_earlier, 0)
    };
    let first_page = after.is_none()
        && item_id.is_none()
        && before.is_none_or(|before| before as usize >= timeline.len());
    let effective_run_limit = explicit_run_limit.unwrap_or(if first_page {
        DEFAULT_THREAD_RUN_LIMIT
    } else {
        0
    });
    let items = page
        .iter()
        .map(|e| read_item(thread, &texts, e, max_chars, offset))
        .collect::<Vec<_>>();
    let mut sorted = all_runs.clone();
    sorted.sort_by_key(|run| std::cmp::Reverse(run["ordinal"].as_u64()));
    let turns = full_projection["providerTurns"].clone();
    let recent = sorted
        .iter()
        .take(effective_run_limit)
        .map(|run| {
            let mut out = json!({
                "runId": run["id"],
                "ordinal": run["ordinal"],
                "status": run["status"],
                "providerInstanceId": run["providerInstanceId"],
                "model": run["modelSelection"]["model"].as_str().unwrap_or("default"),
                "requestedAt": run["requestedAt"],
                "startedAt": run["startedAt"],
                "completedAt": run["completedAt"],
            });
            let exec = executed_model(&turns, run);
            if !exec.is_null() {
                out["executedModel"] = exec;
            }
            out
        })
        .collect::<Vec<_>>();
    let mut detail = thread_summary(host, caller, thread);
    let extra = json!({
        "activeRunId": live(&all_runs).map(|run| run["id"].clone()),
        "titleRegeneration": row["titleRegeneration"],
        "branch": row["branch"],
        "worktreePath": row["worktreePath"],
        "runCount": all_runs.len(),
        "pendingRequestCount": projection["runtimeRequests"].as_array().into_iter().flatten()
            .filter(|r| r["status"] == "pending").count(),
        "archived": thread.archived,
    });
    for (key, value) in extra.as_object().into_iter().flatten() {
        detail[key] = value.clone();
    }
    if !row["lastTitleRegeneration"].is_null() {
        detail["lastTitleRegeneration"] = row["lastTitleRegeneration"].clone();
    }
    let pending_questions = live_question_request_ids(&full_projection);
    if !pending_questions.is_empty() {
        detail["pendingQuestionRequestIds"] = Value::Array(pending_questions);
    }
    // `threadDetail` trims optional false/empty/zero fields to save tokens.
    if let Some(fields) = detail.as_object_mut() {
        fields.remove("waitingForInput");
        if fields.get("pinned") == Some(&Value::Bool(false)) {
            fields.remove("pinned");
        }
        if fields.get("blockedOnThreadWait") == Some(&Value::Bool(false)) {
            fields.remove("blockedOnThreadWait");
        }
        if fields
            .get("pendingBackgroundTasks")
            .and_then(Value::as_array)
            .is_some_and(Vec::is_empty)
        {
            fields.remove("pendingBackgroundTasks");
        }
        let pr_count = fields
            .get("pullRequestCount")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let open_pr_count = fields
            .get("openPullRequestCount")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if pr_count == 0 {
            fields.remove("pullRequests");
            fields.remove("pullRequestCount");
            fields.remove("openPullRequestCount");
        } else if !first_page || open_pr_count == 0 {
            fields.remove("pullRequests");
            fields.remove("openPullRequestCount");
        }
    }
    let mut out = json!({
        "thread": detail,
        "recentRuns": recent,
        "nextPosition": items.last().map(|item| item["position"].clone()),
        "hasMore": has_more,
        "items": items,
    });
    if has_earlier {
        if let Some(first_pos) = items.first().map(|item| item["position"].clone()) {
            if !first_pos.is_null() {
                out["earlierPosition"] = first_pos;
            }
        }
    }
    if items.iter().any(|item| item["textTruncated"] == true) {
        out["note"] = json!(THREAD_READ_TRUNCATED_NOTE);
    }
    if caller.thread.is_some() {
        agent_thread_read_page(id, a, &mut out);
    }
    Ok(out)
}

/// The model a new thread in `project` starts with when the caller names none.
fn default_selection<S: McpHost>(host: &S, project: &Value) -> Option<Value> {
    let settings = host.settings();
    let usable = |s: &Value| s["model"].is_string() && s["instanceId"].is_string();
    for candidate in [
        &project["defaultModelSelection"],
        &settings["defaultModelSelection"],
        &settings["fallbackModelSelection"],
    ] {
        if usable(candidate) {
            return Some(candidate.clone());
        }
    }
    provider_entries(host, None, None, None)
        .into_iter()
        .filter(|p| p["canRunChildTask"] == true)
        .find_map(|p| {
            let model = p["models"][0]["id"].as_str()?.to_owned();
            Some(json!({"instanceId": p["providerInstanceId"], "model": model}))
        })
}

async fn thread_launch<S: McpHost>(host: &Arc<S>, caller: &Caller, a: &Value) -> Outcome {
    let ceiling = caller.writable()?.to_owned();
    let title = required(a, "title")?.to_owned();
    // A result is asked of the first message, which must ask for it.
    let output_schema = a.get("outputSchema").filter(|s| s.is_object()).cloned();
    if let Some(schema) = &output_schema {
        let text = a["message"].as_str().unwrap_or_default();
        let attachments = a["attachments"].as_array().map_or(0, Vec::len);
        let problem = crate::run_output::request_problem(schema, text, attachments);
        if problem.is_some() || text.is_empty() {
            return Err(failure(
                "invalid_request",
                problem.unwrap_or_else(|| {
                    "outputSchema needs a message that asks for the result.".into()
                }),
            ));
        }
    }
    // The first message's attachments: uploads the caller prepared, claimed for
    // the new thread (`attachmentIsPendingUpload`).
    let attachments = a["attachments"].as_array().cloned().unwrap_or_default();
    if attachments.iter().any(|attachment| {
        !attachment["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("pending-"))
    }) {
        return Err(failure(
            "invalid_request",
            "A new thread accepts only pending attachment uploads.",
        ));
    }
    let scratch = arg_bool(a, "scratch")? == Some(true);
    let explicit_project_id = arg_str(a, "projectId")?;
    let strategy = a.get("workspaceStrategy").filter(|v| !v.is_null());
    if scratch && (explicit_project_id.is_some() || strategy.is_some()) {
        return Err(failure(
            "invalid_request",
            "scratch:true picks its own project and folder; omit projectId and workspaceStrategy.",
        ));
    }
    // Inside a thread, its own project, model and modes are the defaults.
    let inherited = caller.thread.clone();
    let project_id = if scratch {
        host.ensure_scratch_project()
            .await
            .map_err(|message| failure("orchestration_error", message))?
    } else if let Some(id) =
        explicit_project_id.or(inherited.as_ref().map(|t| t.project_id.as_str()))
    {
        id.to_owned()
    } else {
        return Err(failure(
            "target_required",
            "Pass projectId: this MCP client is not running inside a T3 thread.",
        ));
    };
    // A new worktree of the project, from a base branch, tag or commit, on a
    // branch the launch names or a generated one. An omitted startFromOrigin
    // follows the new-worktree setting, as the composer's does.
    let mut worktree = match strategy {
        Some(s) if s["type"] == "worktree" && host.prepares_worktrees() => {
            let base = arg_str(s, "baseRef")?.map(str::trim);
            if base == Some("") {
                return Err(invalid_arguments());
            }
            let from_origin = match s.get("startFromOrigin").filter(|v| !v.is_null()) {
                Some(value) => value.as_bool().ok_or_else(invalid_arguments)?,
                None => host.settings()["newWorktreesStartFromOrigin"]
                    .as_bool()
                    .unwrap_or(true),
            };
            let mut resolved =
                json!({"type": "worktree", "baseRef": base, "startFromOrigin": from_origin});
            if let Some(branch) = s.get("branch").filter(|v| !v.is_null()) {
                resolved["branch"] = json!(branch.as_str().ok_or_else(invalid_arguments)?);
            }
            Some(resolved)
        }
        Some(s) if s["type"] != "root" => {
            return Err(failure(
                "invalid_request",
                "This server runs new threads in the project's checkout or a new worktree: use {\"type\":\"root\"} or {\"type\":\"worktree\"}.",
            ));
        }
        _ => None,
    };
    let message = arg_str(a, "message")?.map(str::to_owned);
    let requested_mode = arg_str(a, "runtimeMode")?;
    let requested_interaction = arg_str(a, "interactionMode")?;
    let (project, root) = {
        let store = host.control_state().store.read().await;
        let project = store
            .project_rows
            .get(&project_id)
            .filter(|r| r["deletedAt"].is_null())
            .cloned()
            .ok_or_else(|| failure("invalid_request", "The project was not found."))?;
        let root = store
            .projects
            .get(&project_id)
            .map(|p| p.path.clone())
            .unwrap_or_default();
        (project, root)
    };
    let selection = match a.get("modelSelection").filter(|v| !v.is_null()) {
        Some(selection) => {
            if !selection["model"].is_string() {
                return Err(invalid_arguments());
            }
            let mut selection = selection.clone();
            // The instance is the selection's own, else its (legacy) provider's; one that
            // names neither does not decode (`ModelSelection`).
            if selection["instanceId"].is_null() {
                selection["instanceId"] = selection
                    .get("provider")
                    .cloned()
                    .filter(Value::is_string)
                    .ok_or_else(|| {
                        Refusal::Rpc(
                            -32602,
                            "Invalid parameters for tool 't3_thread_launch': Expected string\n  at [\"modelSelection\"][\"instanceId\"]".into(),
                        )
                    })?;
            }
            selection.as_object_mut().map(|s| s.remove("provider"));
            selection
        }
        None if inherited.as_ref().is_some_and(|t| !t.model.is_empty()) => {
            let thread = inherited.as_ref().expect("checked");
            json!({"instanceId": thread.provider_instance_id, "model": thread.model})
        }
        None => default_selection(&**host, &project).ok_or_else(|| {
            failure(
                "invalid_request",
                "Pass modelSelection: the project has no default model. orchestrator_capabilities lists providers and models.",
            )
        })?,
    };
    let runtime_mode = match requested_mode {
        Some(mode) => {
            let wanted = rank(mode).ok_or_else(invalid_arguments)?;
            if wanted > rank(&ceiling).unwrap_or(0) {
                return Err(failure(
                    "runtime_mode_escalation_denied",
                    format!("Child runtime mode {mode} is broader than parent mode {ceiling}."),
                ));
            }
            mode.to_owned()
        }
        None if inherited.is_some() => ceiling.clone(),
        None => {
            let default = host.settings()["defaultRuntimeMode"]
                .as_str()
                .and_then(rank)
                .unwrap_or(3);
            RUNTIME_MODES[default.min(rank(&ceiling).unwrap_or(0))].to_owned()
        }
    };
    let interaction = match requested_interaction {
        Some("plan") => "plan",
        Some("default") if caller.interaction() == "plan" => {
            return Err(failure(
                "interaction_mode_escalation_denied",
                "Child interaction mode default is broader than parent mode plan.",
            ))
        }
        Some("default") => "default",
        Some(_) => return Err(invalid_arguments()),
        None => caller.interaction(),
    };
    let key = arg_str(a, "clientRequestId")?;
    let command_id = match key {
        Some(key) => format!(
            "mcp:launch:{}",
            hex::encode(<sha2::Sha256 as sha2::Digest>::digest(
                json!([host.environment_id(), key]).to_string().as_bytes()
            ))
        ),
        // `newCommandId`.
        None => format!("mcp:{}", crate::platform::uuid_v4()),
    };
    let thread_id = command_id.clone();
    let replay = {
        let store = host.control_state().store.read().await;
        store.threads.get(&thread_id).map(|t| t.project_id.clone())
    };
    match replay {
        Some(existing) if existing != project_id => {
            return Err(failure(
                "invalid_request",
                "A launch retry must use the original project.",
            ))
        }
        Some(_) => {}
        None => {
            // Refused before any thread exists (`checkWorktreeBase`).
            if let Some(worktree) = &mut worktree {
                if worktree["baseRef"].is_null() {
                    worktree["baseRef"] = json!(host.default_worktree_base(root.clone()).await);
                }
                let title = project["title"].as_str().unwrap_or_default().to_owned();
                host.check_worktree_base(root.clone(), title, worktree.clone())
                    .await
                    .map_err(|(message, hint)| {
                        failure(
                            "invalid_request",
                            format!("{message} No thread was created. {hint}"),
                        )
                    })?;
            }
            let folder = if scratch || host.is_scratch_project(&project_id).await {
                let seed = message.as_deref().unwrap_or(&title);
                host.scratch_thread_folder(&thread_id, seed)
                    .await
                    .map_err(|message| failure("orchestration_error", message))?
            } else {
                None
            };
            // A worktree's path and branch are recorded once it is made; a
            // thread in the project's own checkout has no path, and the branch
            // the launch names, else the checkout's (`launchBranch`).
            let worktree_path = match folder {
                Some(path) => json!(path),
                None => Value::Null,
            };
            let branch = match (&worktree, strategy.and_then(|s| s.get("branch"))) {
                (Some(_), _) => Value::Null,
                (None, Some(branch)) => branch.clone(),
                (None, None) => json!(host.checkout_branch(root.clone()).await),
            };
            let mut create = json!({
                "type": "thread.create",
                "commandId": command_id,
                "threadId": thread_id,
                "projectId": project_id,
                "title": title,
                "modelSelection": selection,
                "runtimeMode": runtime_mode,
                "interactionMode": interaction,
                "branch": branch,
                "worktreePath": worktree_path,
                "createdBy": "agent",
                "creationSource": "mcp",
            });
            // The thread carries the link the caller acts for, if any
            // (`startsThreads` "stamped"), and only then where a link's
            // delegation or workflow run came from.
            let origin = {
                let store = host.control_state().store.read().await;
                threads::caller_link_origin(&store, caller)
            };
            if let Some(origin) = origin {
                create["linkOrigin"] = origin;
                for key in ["delegatedFrom", "workflowRun"] {
                    if let Some(value) = a.get(key).filter(|v| v.is_object()) {
                        create[key] = value.clone();
                    }
                }
            }
            // The first message, with its uploads claimed for the new thread, starts
            // a run that waits for its workspace (`launchThread`'s `defer_start`).
            let claimed = if attachments.is_empty() {
                json!({"attachments": [], "paths": []})
            } else {
                host.attachment_store(
                    "claim",
                    json!({"threadId": thread_id, "attachments": attachments}),
                )
                .await
                .map_err(|(_, message)| failure("orchestration_error", message))?
            };
            if message.is_some() || !attachments.is_empty() {
                let mut initial = json!({
                    "messageId": command_id,
                    "text": message.clone().unwrap_or_default(),
                    "attachments": claimed["attachments"],
                });
                // A host that prepares workspaces starts the run once it has
                // (`defer_start`); another starts it at once.
                if host.prepares_worktrees() {
                    initial["workspaceStrategy"] =
                        worktree.clone().unwrap_or_else(|| json!({"type": "root"}));
                }
                // A thread's agent names itself as the sender.
                if let Some(sender) = caller.granted.thread.as_ref() {
                    initial["senderThreadId"] = json!(sender.thread_id);
                }
                if let Some(schema) = &output_schema {
                    initial["outputSchema"] = schema.clone();
                }
                create["initialMessage"] = initial;
            }
            if let Err(error) = host.dispatch(create).await {
                if !attachments.is_empty() {
                    let _ = host
                        .attachment_store("release", json!({"paths": claimed["paths"]}))
                        .await;
                }
                return Err(failure("orchestration_error", dispatch_message(&error)));
            }
            // Its workspace is prepared in the background.
            let preparing = {
                let store = host.control_state().store.read().await;
                store.threads.get(&thread_id).and_then(|thread| {
                    thread
                        .runs
                        .iter()
                        .find(|run| run.status == "preparing")
                        .map(|run| run.wire_id())
                })
            };
            if let Some(run_id) = preparing {
                host.prepare_delegated_run(command_id.clone(), thread_id.clone(), run_id);
            }
            // Auto-group the launched thread with its parent when Thread groups is on.
            let is_delegated_or_workflow = a.get("delegatedFrom").is_some_and(Value::is_object)
                || a.get("workflowRun").is_some_and(Value::is_object);
            if !is_delegated_or_workflow {
                if let Some(parent_scope) = caller.granted.thread.as_ref() {
                    group_spawned_thread(host, &parent_scope.thread_id, &thread_id).await;
                }
            }
        }
    }
    let store = host.control_state().store.read().await;
    let thread = find_thread(&store, &thread_id)?;
    let projection = thread.projection();
    let run = runs(&projection)
        .into_iter()
        .find(|run| run["userMessageId"] == command_id.as_str());
    let row = thread.stored_row();
    Ok(json!({
        "threadId": thread.id,
        "link": thread_link(&**host, caller, &thread.id, &thread.title),
        "projectId": thread.project_id,
        "modelSelection": row["modelSelection"],
        "runId": run.as_ref().map(|r| r["id"].clone()),
        "status": run.as_ref().map(|r| r["status"].clone()),
    }))
}

/// The thread's latest run whose provider turn is running, which a steer or
/// a restart can join (`latestSteerableRun`).
fn steerable_run(projection: &Value) -> Option<String> {
    let turns = projection["providerTurns"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    runs(projection)
        .into_iter()
        .filter(|run| {
            run["status"] == "running"
                && !run["activeAttemptId"].is_null()
                && turns.iter().any(|turn| {
                    turn["runAttemptId"] == run["activeAttemptId"] && turn["status"] == "running"
                })
        })
        .max_by_key(|run| run["ordinal"].as_u64())
        .and_then(|run| run["id"].as_str().map(str::to_owned))
}

/// Whether `sender`'s own earlier message still waits in the thread's
/// queue: an automatic send then queues behind it rather than overtake it.
fn own_queued_message(projection: &Value, sender: Option<&str>) -> bool {
    let Some(sender) = sender else {
        return false;
    };
    let messages = projection["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    runs(projection)
        .iter()
        .filter(|run| run["status"] == "queued" && run["queueHeld"] != true)
        .any(|run| {
            messages.iter().any(|message| {
                message["id"] == run["userMessageId"]
                    && message["createdBy"] == "agent"
                    && message["senderThreadId"] == sender
            })
        })
}

/// How a send reached its thread (`ThreadManagementSendResult.delivery`):
/// joined the running turn, queued, started, or (a restart) stopped the
/// running turn to run next.
fn delivery(mode: &str, steered: bool, run: &Value) -> &'static str {
    match (steered, run["status"].as_str()) {
        (true, _) if mode == "restart" => "restarted",
        (true, _) => "steered",
        (false, Some("queued")) if mode == "restart" => "restarted",
        (false, Some("queued")) => "queued",
        _ => "started",
    }
}

fn dispatch_message(error: &Value) -> String {
    error["message"]
        .as_str()
        .or(error["detail"].as_str())
        .or(error.as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| error.to_string())
}

/// Refuses work on a thread whose mode is broader than this call may drive.
fn within_limits(caller: &Caller, row: &Value) -> Result<(), Refusal> {
    let ceiling = caller.writable()?;
    let mode = row["runtimeMode"].as_str().unwrap_or("full-access");
    if rank(mode).unwrap_or(3) > rank(ceiling).unwrap_or(0) {
        return Err(failure(
            "runtime_mode_escalation_denied",
            format!("The thread runs in {mode}, above this client's {ceiling}."),
        ));
    }
    if caller.plan_only && row["interactionMode"] != "plan" {
        return Err(failure(
            "interaction_mode_escalation_denied",
            "The thread runs in default mode, above this client's plan mode.",
        ));
    }
    Ok(())
}

async fn thread_send<S: McpHost>(host: &Arc<S>, caller: &Caller, a: &Value) -> Outcome {
    let id = required(a, "threadId")?.to_owned();
    let text = required(a, "message")?.to_owned();
    let mut mode = arg_str(a, "mode")?.unwrap_or("auto");
    if !matches!(mode, "auto" | "queue" | "steer" | "restart") {
        return Err(invalid_arguments());
    }
    // A fresh send, or one that asks for a result, never joins a running turn.
    let output_schema = a.get("outputSchema").filter(|s| s.is_object()).cloned();
    let fresh = arg_bool(a, "freshContext")? == Some(true);
    if (output_schema.is_some() || fresh) && matches!(mode, "steer" | "restart") {
        mode = "queue";
    }
    let (busy, steerable, live_questions, own_queued, title, selection) = {
        let store = host.control_state().store.read().await;
        let thread = find_thread(&store, &id)?;
        let row = thread.stored_row();
        within_limits(caller, &row)?;
        threads::same_link(&store, caller, &row)?;
        if is_provider_native_subagent(&row) {
            let parent_id = row["lineage"]["parentThreadId"].as_str();
            let caller_id = caller.granted.thread.as_ref().map(|t| t.thread_id.as_str());
            let next = if parent_id.is_some() && caller_id == parent_id {
                " It is your own subagent: use your provider's subagent tool if it can still reach it.".to_owned()
            } else if let Some(parent_id) = parent_id {
                format!(" To change its work, message its parent thread {parent_id}.")
            } else {
                String::new()
            };
            return Err(failure(
                "thread_not_sendable",
                format!(
                    "Nothing was sent: thread {id} is a subagent its provider runs, so it is read-only. Do not send to it again. t3_thread_read shows its work.{next}"
                ),
            ));
        }
        if let Some(problem) = output_schema
            .as_ref()
            .and_then(|schema| crate::run_output::request_problem(schema, &text, 0))
        {
            return Err(failure("invalid_request", problem));
        }
        let projection = thread.full_projection();
        let sender = caller.granted.thread.as_ref().map(|t| t.thread_id.as_str());
        (
            active(&runs(&projection)).is_some()
                || thread.runs.iter().any(|run| {
                    // The run has settled on the wire, but commands queue behind its checkpoint.
                    run.status == "running" && thread.projected_run_status(run).0 == "completed"
                }),
            steerable_run(&projection),
            live_question_request_ids(&projection),
            own_queued_message(&projection, sender),
            thread.title.clone(),
            row["modelSelection"].clone(),
        )
    };
    let checkpoint_pending = host
        .control_state()
        .checkpoint_pending
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&id)
        .is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(2));
    let busy = busy || checkpoint_pending;
    // The reference's stable ids (`stableOperationMessageId`, `stableCommandId`).
    let key = arg_str(a, "clientRequestId")?
        .map(str::to_owned)
        .unwrap_or_else(|| crate::platform::uuid_v4().to_string());
    let part = crate::thread_projection::uri_component;
    let stable = |prefix: &str| {
        format!(
            "{prefix}:mcp:{}:thread-send:{}",
            part(&caller.request_namespace()),
            part(&key)
        )
    };
    let message_id = stable("message");
    let command_id = stable("command");
    let already = {
        let store = host.control_state().store.read().await;
        find_thread(&store, &id)?
            .messages
            .iter()
            .any(|m| m.id == message_id)
    };
    // A steer or a restart goes to the running turn, and so does an
    // automatic send unless the sender's own earlier message still waits in
    // the queue (`latestSteerableRun`, `resolveMessageDispatch`).
    let explicit = matches!(mode, "steer" | "restart");
    // A steer without a live provider turn starts or queues a new turn.
    // Only restart requires one, except when replaying a recorded command.
    if mode == "restart" && steerable.is_none() && !already {
        return Err(failure(
            "thread_not_sendable",
            format!(
                "Thread {id} has no running turn that can be restarted. Send with mode: \"auto\" or \"queue\" to start a new turn there."
            ),
        ));
    }
    let dispatch_mode = match &steerable {
        Some(target) if explicit || (mode == "auto" && !own_queued) => {
            if mode != "restart" && !live_questions.is_empty() && !already {
                let ids: Vec<&str> = live_questions.iter().filter_map(Value::as_str).collect();
                return Err(failure(
                    "thread_not_sendable",
                    format!(
                        "Nothing was sent: thread {id} is waiting on a question, and a message cannot reach it. Read the question with t3_pending_request action read, threadId {id}, and requestId {}. Answer it with action respond only when the answer follows from the user's instructions; otherwise ask the user. Never guess an answer.",
                        ids.join(" or ")
                    ),
                ));
            }
            json!({
                "type": if mode == "restart" { "restart_active" } else { "steer_active" },
                "targetRunId": target,
            })
        }
        _ if mode == "queue" || busy => json!({"type": "queue_after_active"}),
        _ => json!({"type": "start_immediately"}),
    };
    if !already {
        let mut dispatch = json!({
            "type": "message.dispatch",
            "commandId": command_id,
            "threadId": id,
            "messageId": message_id,
            "text": text,
            "attachments": [],
            "dispatchMode": dispatch_mode,
            "createdBy": "agent",
            "creationSource": "mcp",
        });
        if fresh {
            dispatch["freshContext"] = json!(true);
        }
        // A thread's agent names itself as the sender.
        if let Some(sender) = caller.granted.thread.as_ref() {
            dispatch["senderThreadId"] = json!(sender.thread_id);
        }
        if selection.is_object() {
            dispatch["modelSelection"] = selection;
        }
        if let Some(schema) = &output_schema {
            dispatch["outputSchema"] = schema.clone();
        }
        host.dispatch(dispatch).await.map_err(|e| {
            failure(
                "orchestration_error",
                format!("Unable to send to thread {id}: {}", dispatch_message(&e)),
            )
        })?;
    }
    let store = host.control_state().store.read().await;
    let thread = find_thread(&store, &id)?;
    let all = runs(&thread.projection());
    // A steered message joins its target's run; any other has its own.
    let steered_into = thread
        .messages
        .iter()
        .find(|m| m.id == message_id)
        .and_then(|m| m.steer.as_ref())
        .and_then(|steer| steer["runId"].as_str().map(str::to_owned));
    let own = all
        .iter()
        .find(|run| run["userMessageId"] == message_id.as_str())
        .cloned();
    let run = own
        .clone()
        .or_else(|| {
            steered_into
                .as_deref()
                .and_then(|target| all.iter().find(|run| run["id"] == target).cloned())
        })
        .ok_or_else(|| {
            failure(
                "orchestration_error",
                format!("Unable to send to thread {id}."),
            )
        })?;
    let reported_status = if checkpoint_pending {
        json!("queued")
    } else if run["status"] == "running" && run["activeAttemptId"].is_null() {
        json!("starting")
    } else {
        run["status"].clone()
    };
    let reported_delivery = if checkpoint_pending {
        "queued"
    } else {
        delivery(mode, own.is_none(), &run)
    };
    let mut answer = json!({
        "threadId": id,
        "link": thread_link(&**host, caller, &id, &title),
        "messageId": message_id,
        "runId": run["id"],
        // Rust records a run as running from its start; the reference's run is
        // starting until its provider turn has an attempt.
        "status": reported_status,
        "delivery": reported_delivery,
    });
    let full = thread.full_projection();
    if reported_delivery == "steered" {
        if let Some(turn_item) = full["turnItems"].as_array().and_then(|items| {
            items
                .iter()
                .find(|i| i["type"] == "user_message" && i["messageId"] == message_id.as_str())
        }) {
            let parse_ms = |s: &str| {
                time::OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339)
                    .ok()
                    .map(|t| t.unix_timestamp_nanos() / 1_000_000)
            };
            let read = turn_item["status"] == "completed"
                && turn_item["startedAt"]
                    .as_str()
                    .zip(turn_item["completedAt"].as_str())
                    .and_then(|(s, c)| parse_ms(s).zip(parse_ms(c)))
                    .is_some_and(|(started, completed)| completed > started);
            answer["read"] = json!(read);
        }
    }
    // A send that started follow-up work names the task it became.
    let task_id = full["runs"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|r| r["id"] == run["id"])
        .map(|r| r["delegatedTaskId"].clone())
        .filter(|t| !t.is_null());
    if let Some(task_id) = task_id {
        answer["taskId"] = task_id;
    }
    Ok(answer)
}

fn run_ts(r: &Value) -> &str {
    r["completedAt"]
        .as_str()
        .or_else(|| r["startedAt"].as_str())
        .or_else(|| r["createdAt"].as_str())
        .unwrap_or("")
}

fn run_ran_after(a: &Value, b: &Value) -> bool {
    let a_ts = run_ts(a);
    let b_ts = run_ts(b);
    if a_ts != b_ts {
        a_ts > b_ts
    } else {
        a["ordinal"].as_u64().unwrap_or(0) > b["ordinal"].as_u64().unwrap_or(0)
    }
}

fn delegated_work_result(
    proj: &Value,
    anchor_run: &Value,
    scoped_to_run: bool,
    question_runs: Option<&mut std::collections::HashSet<String>>,
    has_pending_continuation: impl FnOnce(&std::collections::HashSet<&str>) -> bool,
) -> Option<Value> {
    let all_runs = runs(proj);
    let all_messages = proj["messages"].as_array().cloned().unwrap_or_default();
    let all_subagents = proj["subagents"].as_array().cloned().unwrap_or_default();
    let all_provider_threads = proj["providerThreads"]
        .as_array()
        .cloned()
        .unwrap_or_default();

    let mut dropped = std::collections::HashSet::<String>::new();
    if scoped_to_run {
        let anchor_ordinal = anchor_run["ordinal"].as_u64().unwrap_or(0);
        let runs_by_id: std::collections::HashMap<&str, &Value> = all_runs
            .iter()
            .filter_map(|r| Some((r["id"].as_str()?, r)))
            .collect();
        let mut continued = std::collections::HashSet::<String>::new();
        let mut cursor = anchor_run["restartContinuationOfRunId"].as_str();
        while let Some(ancestor) = cursor {
            if !continued.insert(ancestor.to_owned()) {
                break;
            }
            cursor = runs_by_id
                .get(ancestor)
                .and_then(|r| r["restartContinuationOfRunId"].as_str());
        }
        for run in &all_runs {
            if let Some(rid) = run["id"].as_str() {
                if run["ordinal"].as_u64().unwrap_or(0) < anchor_ordinal && !continued.contains(rid)
                {
                    dropped.insert(rid.to_owned());
                }
            }
        }
        let mut later_runs: Vec<&Value> = all_runs
            .iter()
            .filter(|r| r["ordinal"].as_u64().unwrap_or(0) > anchor_ordinal)
            .collect();
        later_runs.sort_by_key(|r| r["ordinal"].as_u64().unwrap_or(0));
        let mut messages_by_run: std::collections::HashMap<&str, Vec<&Value>> =
            std::collections::HashMap::new();
        for msg in &all_messages {
            if msg["role"].as_str() == Some("user") {
                if let Some(rid) = msg["runId"].as_str() {
                    messages_by_run.entry(rid).or_default().push(msg);
                }
            }
        }
        for run in later_runs {
            let Some(rid) = run["id"].as_str() else {
                continue;
            };
            if let Some(parent) = run["restartContinuationOfRunId"].as_str() {
                if dropped.contains(parent) {
                    dropped.insert(rid.to_owned());
                }
                continue;
            }
            let own = messages_by_run.get(rid).map(Vec::as_slice).unwrap_or(&[]);
            let wakes: Vec<&str> = own
                .iter()
                .filter_map(|msg| {
                    msg["delegatedCompletion"]["parentRunId"]
                        .as_str()
                        .or_else(|| msg["notification"]["sourceRunId"].as_str())
                })
                .collect();
            if wakes.iter().any(|parent_id| !dropped.contains(*parent_id)) {
                continue;
            }
            if !wakes.is_empty() || own.iter().any(|msg| msg["notification"].is_null()) {
                dropped.insert(rid.to_owned());
            }
        }
    }

    let kept = |run_id: Option<&str>| run_id.is_none_or(|id| !dropped.contains(id));
    let kept_runs: Vec<&Value> = all_runs.iter().filter(|r| kept(r["id"].as_str())).collect();
    let kept_messages: Vec<&Value> = all_messages
        .iter()
        .filter(|m| kept(m["runId"].as_str()))
        .collect();
    let kept_subagents: Vec<&Value> = all_subagents
        .iter()
        .filter(|t| kept(t["runId"].as_str()))
        .collect();

    let monitor_update_ids: std::collections::HashSet<&str> = kept_messages
        .iter()
        .filter(|m| {
            m["notification"]["source"]["kind"].as_str() == Some("monitor")
                && m["notification"]["outcome"].as_str() == Some("updated")
        })
        .filter_map(|m| m["runId"].as_str())
        .collect();
    let monitor_runs: std::collections::HashSet<&str> = kept_runs
        .iter()
        .filter(|r| matches!(r["status"].as_str(), Some("completed" | "queued")))
        .filter_map(|r| r["id"].as_str())
        .filter(|id| monitor_update_ids.contains(id))
        .collect();

    let work_runs: Vec<&Value> = kept_runs
        .iter()
        .copied()
        .filter(|r| {
            r["status"].as_str() != Some("rolled_back")
                && r["id"].as_str().is_none_or(|id| !monitor_runs.contains(id))
        })
        .collect();

    if let Some(ids) = question_runs {
        ids.extend(
            kept_runs
                .iter()
                .filter(|r| {
                    r["status"] != "queued"
                        && !TERMINAL.contains(&r["status"].as_str().unwrap_or_default())
                })
                .filter_map(|r| r["id"].as_str().map(str::to_owned)),
        );
    }
    let held = |r: &&Value| r["status"].as_str() == Some("queued") && r["queueHeld"] == true;
    let active = work_runs.iter().any(|r| {
        let status = r["status"].as_str().unwrap_or("failed");
        !TERMINAL.contains(&status) && !held(r)
    });
    let user_run_ids: std::collections::HashSet<&str> = kept_messages
        .iter()
        .filter(|m| m["createdBy"].as_str() == Some("user") && m["notification"].is_null())
        .filter_map(|m| m["runId"].as_str())
        .collect();
    let awaits_user_run = work_runs
        .iter()
        .any(|r| held(r) && r["id"].as_str().is_some_and(|id| user_run_ids.contains(id)));

    let subagent_holds = kept_subagents.iter().any(|task| {
        let status = task["status"].as_str().unwrap_or("");
        let work_active = !TERMINAL.contains(&status) && status != "idle" && !status.is_empty();
        let delivery_pending = status != "idle"
            && matches!(
                task["completionDelivery"]["state"].as_str(),
                Some("pending" | "claimed")
            );
        work_active || delivery_pending
    });
    let bg_holds = all_provider_threads.iter().any(|pt| {
        pt["pendingBackgroundTasks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|task| kept(task["runId"].as_str()))
            .any(|task| {
                task["awaited"] == true
                    || matches!(task["kind"].as_str(), Some("subagent" | "background_task"))
            })
    });

    let mut candidate_results: Vec<&Value> = work_runs
        .iter()
        .copied()
        .filter(|r| {
            let status = r["status"].as_str().unwrap_or("");
            TERMINAL.contains(&status)
                && (r["startedAt"].is_string() || r["ordinal"].as_u64() == Some(1))
        })
        .collect();
    candidate_results.sort_by(|a, b| {
        if run_ran_after(a, b) {
            std::cmp::Ordering::Less
        } else if run_ran_after(b, a) {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    });
    let result_run = candidate_results.first().copied().cloned();

    if result_run.is_none()
        && kept_runs
            .iter()
            .all(|r| TERMINAL.contains(&r["status"].as_str().unwrap_or("")))
    {
        return kept_runs
            .iter()
            .max_by_key(|r| r["ordinal"].as_u64().unwrap_or(0))
            .copied()
            .cloned();
    }
    if active || awaits_user_run || subagent_holds || bg_holds {
        return None;
    }
    let result_run = result_run?;
    let result_id = result_run["id"].as_str().unwrap_or_default();
    let check_ids: std::collections::HashSet<&str> = kept_runs
        .iter()
        .filter(|candidate| {
            candidate["id"].as_str() == Some(result_id) || run_ran_after(candidate, &result_run)
        })
        .filter_map(|candidate| candidate["id"].as_str())
        .collect();
    if has_pending_continuation(&check_ids) {
        return None;
    }
    Some(result_run)
}

/// Follows the `restartContinuationOfRunId` chain forward from `anchor` to the
/// latest restart continuation (matching `ThreadManagementService.ts:latestRestartContinuation`).
fn latest_restart_continuation(all_runs: &[Value], anchor: &Value) -> Value {
    let mut current = anchor;
    let mut visited = std::collections::HashSet::new();
    if let Some(id) = current["id"].as_str() {
        visited.insert(id.to_owned());
    }
    while let Some(current_id) = current["id"].as_str() {
        let next = all_runs
            .iter()
            .filter(|r| {
                r["restartContinuationOfRunId"].as_str() == Some(current_id)
                    && r["id"].as_str().is_some_and(|id| !visited.contains(id))
            })
            .max_by_key(|r| r["ordinal"].as_u64().unwrap_or(0));
        let Some(next_run) = next else {
            break;
        };
        if let Some(id) = next_run["id"].as_str() {
            visited.insert(id.to_owned());
        }
        current = next_run;
    }
    current.clone()
}

// canonicalJsonDigest on an already sorted array of question IDs. The
// reference folds the two bytes of each JS code unit in little-endian order.
fn question_digest(ids: &[String]) -> String {
    let hash = json!(ids)
        .to_string()
        .encode_utf16()
        .flat_map(u16::to_le_bytes)
        .fold(0xcbf29ce484222325u64, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
        });
    format!("{hash:016x}")
}

fn blocking_questions(proj: &Value, run_ids: &std::collections::HashSet<String>) -> Vec<String> {
    let mut ids: Vec<_> = proj["runtimeRequests"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|q| {
            q["kind"] == "user_input"
                && q["status"] == "pending"
                && q["responseCapability"]["type"] == "live"
        })
        .filter(|q| {
            proj["nodes"].as_array().into_iter().flatten().any(|n| {
                n["id"] == q["nodeId"] && n["runId"].as_str().is_some_and(|id| run_ids.contains(id))
            })
        })
        .filter_map(|q| q["id"].as_str().map(str::to_owned))
        .collect();
    ids.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
    ids
}

async fn thread_wait<S: McpHost>(host: &S, caller: &Caller, a: &Value) -> Outcome {
    let id = required(a, "threadId")?.to_owned();
    let until_output = arg_bool(a, "untilOutput")? == Some(true);
    let until_delegated = arg_bool(a, "untilDelegatedWorkSettled")? == Some(true);
    let run_id = arg_str(a, "runId")?.map(str::to_owned);
    let timeout = match a.get("timeoutMs") {
        None | Some(Value::Null) => DEFAULT_WAIT_TIMEOUT_MS,
        Some(v) => {
            let raw = v.as_f64().ok_or_else(invalid_arguments)?;
            if caller.granted.peer_link {
                (raw as i64).clamp(1, MAX_WAIT_TIMEOUT_MS)
            } else if !raw.is_finite() || raw < 1.0 {
                return Err(failure(
                    "invalid_request",
                    format!(
                        "timeoutMs ({v}) must be between 1 and {MAX_WAIT_TIMEOUT_MS} ms for t3_thread_wait (default {DEFAULT_WAIT_TIMEOUT_MS})."
                    ),
                ));
            } else if raw > MAX_WAIT_TIMEOUT_MS as f64 {
                return Err(failure(
                    "invalid_request",
                    format!(
                        "timeoutMs ({v}) exceeds the {MAX_WAIT_TIMEOUT_MS} ms maximum for t3_thread_wait. Pass timeoutMs <= {MAX_WAIT_TIMEOUT_MS} (default {DEFAULT_WAIT_TIMEOUT_MS}) and call again on timeout."
                    ),
                ));
            } else {
                raw as i64
            }
        }
    };
    let deadline = crate::platform::now_ms() + timeout;
    let mut events = host.control_state().events.subscribe();
    loop {
        let evaluated = {
            let store = host.control_state().store.read().await;
            let thread = find_thread(&store, &id)?;
            let proj = thread.projection();
            let all = runs(&proj);
            let selected = match run_id.as_deref() {
                Some(wanted) => Some(
                    all.iter()
                        .find(|run| run["id"] == wanted)
                        .cloned()
                        .ok_or_else(|| {
                            failure("invalid_request", "The run was not found in this thread.")
                        })?,
                ),
                None => latest(&all).cloned(),
            };
            selected.map(|anchor| {
                // Follow any dispatched restart continuation for status, output,
                // and settlement while keeping `anchor` for delegated-work lineage
                // filtering (`ThreadManagementService.ts:1213-1221`).
                let run = latest_restart_continuation(&all, &anchor);
                let status = run["status"].as_str().unwrap_or("failed").to_owned();
                let owes_output = until_output
                    && status == "completed"
                    && run["outputSchema"].is_object()
                    && run["output"].is_null();
                let base_terminal = TERMINAL.contains(&status.as_str());
                let settings = host.settings();
                let now_iso = crate::auth_service::iso(crate::platform::now_ms());
                let pending_restart = base_terminal
                    && run["id"].as_str().is_some_and(|rid| {
                        let single: std::collections::HashSet<&str> = [rid].into_iter().collect();
                        crate::runtime_recovery::any_run_continuation_pending(
                            thread, &single, &settings, &now_iso,
                        )
                    });
                let base_settled = base_terminal && !owes_output && !pending_restart;
                let mut active = std::collections::HashSet::new();
                if caller.question_cursor.is_some() && !base_terminal && status != "queued" {
                    active.insert(run["id"].as_str().unwrap_or_default().to_owned());
                }
                let (settled, result_run) = if base_settled && until_delegated {
                    let never_started =
                        run["startedAt"].is_null() && run["ordinal"].as_u64() != Some(1);
                    if run_id.is_some() && never_started {
                        (true, Some(run.clone()))
                    } else {
                        let rr = delegated_work_result(
                            &proj,
                            &anchor,
                            run_id.is_some(),
                            caller.question_cursor.as_ref().map(|_| &mut active),
                            |ids| {
                                crate::runtime_recovery::any_run_continuation_pending(
                                    thread, ids, &settings, &now_iso,
                                )
                            },
                        );
                        (rr.is_some(), rr)
                    }
                } else {
                    (base_settled, None)
                };
                let questions = caller.question_cursor.as_ref().and_then(|cursor| {
                    let ids = blocking_questions(&proj, &active);
                    (question_digest(&ids) != *cursor).then_some(ids)
                });
                (run, status, settled, result_run, questions)
            })
        };
        let Some((run, status, settled, result_run, questions)) = evaluated else {
            return Ok(json!({"threadId": id, "runId": null, "status": "idle", "timedOut": false}));
        };
        let now = crate::platform::now_ms();
        if settled || questions.is_some() || now >= deadline {
            let mut answer = json!({
                "threadId": id,
                "runId": run["id"],
                "status": status,
                "timedOut": !settled && questions.is_none(),
            });
            if let Some(ids) = questions {
                answer["pendingQuestionRequestIds"] = json!(ids);
            } else if let Some(rr) = result_run {
                answer["resultRun"] = json!({
                    "runId": rr["id"],
                    "status": rr["status"],
                });
            }
            if run["output"].is_object() {
                answer["output"] = run["output"]["value"].clone();
            }
            return Ok(answer);
        }
        let pause = (deadline - now).clamp(1, WAIT_POLL_MS as i64) as u64;
        let timer = host.sleep(std::time::Duration::from_millis(pause));
        tokio::pin!(timer);
        loop {
            tokio::select! {
                _ = &mut timer => break,
                event = events.recv() => match event {
                    Ok(event) if event.event.thread_id() != Some(id.as_str()) => continue,
                    _ => break,
                }
            }
        }
    }
}

async fn thread_interrupt<S: McpHost>(host: &Arc<S>, caller: &Caller, a: &Value) -> Outcome {
    let id = required(a, "threadId")?.to_owned();
    let run_id = arg_str(a, "runId")?.map(str::to_owned);
    let stop = arg_bool(a, "stop")?.unwrap_or(false);
    if a["reason"]
        .as_str()
        .is_some_and(|r| r.chars().count() > 2000)
    {
        return Err(invalid_arguments());
    }
    let target = {
        let store = host.control_state().store.read().await;
        let Some(thread) = store
            .threads
            .get(&id)
            .filter(|t| t.stored_row()["deletedAt"].is_null())
        else {
            return Err(threads::thread_not_found_hint(
                host.as_ref(),
                &store,
                caller,
                &id,
                &format!("Thread {id} was not found."),
            ));
        };
        let row = thread.stored_row();
        within_limits(caller, &row)?;
        threads::same_link(&store, caller, &row)?;
        let all = runs(&thread.projection());
        match run_id.as_deref() {
            Some(wanted) => Some(
                all.iter()
                    .find(|run| run["id"] == wanted)
                    .cloned()
                    .ok_or_else(|| {
                        failure("invalid_request", "The run was not found in this thread.")
                    })?,
            ),
            None => active(&all).cloned(),
        }
    };
    let Some(run) = target else {
        return Ok(json!({"threadId": id, "runId": null, "status": "no_active_run"}));
    };
    let status = run["status"].as_str().unwrap_or("failed");
    if TERMINAL.contains(&status) {
        return Ok(json!({"threadId": id, "runId": run["id"], "status": status}));
    }
    let command_id = format!("mcp:interrupt:{}", crate::platform::uuid_v4().simple());
    let command = if stop {
        json!({"type": "thread.stop", "commandId": command_id, "threadId": id})
    } else {
        json!({"type": "run.interrupt", "commandId": command_id, "threadId": id, "runId": run["id"]})
    };
    host.dispatch(command).await.map_err(|e| {
        failure(
            "orchestration_error",
            format!("Unable to interrupt thread {id}: {}", dispatch_message(&e)),
        )
    })?;
    Ok(json!({"threadId": id, "runId": run["id"], "status": "interrupt_requested"}))
}

async fn thread_force_stop<S: McpHost>(host: &Arc<S>, caller: &Caller, a: &Value) -> Outcome {
    if caller.granted.thread.is_some() {
        return Err(failure(
            "capability_denied",
            "Force stop requires an external MCP client.",
        ));
    }
    let id = required(a, "threadId")?.to_owned();
    let run_id = required(a, "runId")?.to_owned();
    {
        let store = host.control_state().store.read().await;
        let Some(thread) = store
            .threads
            .get(&id)
            .filter(|t| t.stored_row()["deletedAt"].is_null())
        else {
            return Err(threads::thread_not_found_hint(
                host.as_ref(),
                &store,
                caller,
                &id,
                &format!("Thread {id} was not found."),
            ));
        };
        let row = thread.stored_row();
        within_limits(caller, &row)?;
        threads::same_link(&store, caller, &row)?;
    }
    match host.force_stop_thread(id.clone(), Some(run_id)).await {
        Ok(result) => Ok(result),
        Err(crate::orchestration::ForceStopError::NotFound) => Err(failure(
            "thread_not_found",
            format!("Thread {id} was not found."),
        )),
        Err(crate::orchestration::ForceStopError::Superseded) => Err(failure(
            "thread_not_interruptible",
            "A new turn started, so nothing was force stopped.",
        )),
        Err(crate::orchestration::ForceStopError::Failed(message)) => Err(failure(
            "orchestration_error",
            format!("Unable to force stop thread {id}: {message}"),
        )),
    }
}

/// Auto-groups a newly spawned thread with `parent_id` when Labs → Thread groups is on
/// (`SpawnGroup.groupSpawnedThread`).
pub(super) async fn group_spawned_thread<S: McpHost>(
    host: &Arc<S>,
    parent_id: &str,
    child_id: &str,
) {
    if !host.thread_groups_enabled() {
        return;
    }
    let parent_row = {
        let store = host.control_state().store.read().await;
        let Some(parent) = store.threads.get(parent_id) else {
            return;
        };
        parent.stored_row()
    };
    let existing_group = parent_row.get("group").filter(|v| v.is_object()).cloned();
    let group = match existing_group {
        Some(group) => group,
        None => {
            let Some(new_group) = crate::orchestration::new_group_for_thread(&parent_row) else {
                return;
            };
            let _ = host
                .dispatch(json!({
                    "type": "thread.group.set",
                    "commandId": format!("spawn-group:parent:{parent_id}:{child_id}"),
                    "threadId": parent_id,
                    "group": new_group,
                    "expectedGroup": Value::Null,
                }))
                .await;
            // Re-read parent in case a racing launch grouped it first.
            let store = host.control_state().store.read().await;
            store
                .threads
                .get(parent_id)
                .and_then(|t| {
                    t.stored_row()
                        .get("group")
                        .filter(|v| v.is_object())
                        .cloned()
                })
                .unwrap_or(new_group)
        }
    };
    let _ = host
        .dispatch(json!({
            "type": "thread.group.set",
            "commandId": format!("spawn-group:child:{child_id}"),
            "threadId": child_id,
            "group": group,
            "expectedGroup": Value::Null,
        }))
        .await;
}

/// What an agent hears when it names another machine while the beta is off here.
const LINKED_ENVIRONMENTS_OFF: &str = "Linked environments is turned off on this machine by its organization's policy, so no tool can act on another machine. Leave out environmentId to work here.";
const FULL_ACCESS_REQUIRED: &str = "Changing projects or environment settings needs a live full-access/default calling thread or a full-access client.";
const FORWARDED_DEFAULT_WAIT_MS: u64 = 30_000;
const FORWARDED_MAX_WAIT_MS: u64 = 45_000;

/// What a call names as `environmentId`, when that is another environment.
/// `Err` when it is not an id at all.
pub(super) fn linked_target<'a, S: McpHost>(
    host: &S,
    name: &str,
    args: &'a Value,
) -> Result<Option<&'a str>, Refusal> {
    // Only a tool whose `environmentId` is the environment to act in runs
    // there; the link and handoff tools name a machine for their own reasons.
    if links_only(name) || matches!(name, "t3_thread_handoff" | "t3_thread_import") {
        return Ok(None);
    }
    match args.get("environmentId") {
        // The advertised codec takes null for an optional field.
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(id)) if id.is_empty() => Err(invalid_arguments()),
        Some(Value::String(id)) => Ok((id != host.environment_id()).then_some(id.as_str())),
        Some(_) => Err(Refusal::Rpc(
            -32602,
            format!("Invalid parameters for tool '{name}': Expected string | null\n  at [\"environmentId\"]"),
        )),
    }
}

impl Caller {
    /// The modes this caller's writes are capped at (`clientModeCeiling`).
    fn limits(&self) -> (&'static str, &'static str) {
        if let Some(thread) = &self.thread {
            return (
                RUNTIME_MODES[rank(&thread.runtime_mode).unwrap_or(0)],
                self.interaction(),
            );
        }
        let approved = rank(&self.granted.access).unwrap_or(0);
        let runtime = self
            .runtime_limit
            .as_deref()
            .and_then(rank)
            .map_or(approved, |asked| asked.min(approved));
        (RUNTIME_MODES[runtime], self.interaction())
    }
    /// What scopes this caller's retry keys (`requestNamespace`): its
    /// provider session, or `client:<session>` for an outside client.
    fn request_namespace(&self) -> String {
        match &self.granted.thread {
            Some(scope) => scope.provider_session_id.clone(),
            None => format!("client:{}", self.granted.session_id),
        }
    }
    /// `refuseReadOnlyClient`: the check a changing tool makes before it goes to a link.
    fn refuse_read_only(&self) -> Result<(), Refusal> {
        if self.granted.access == "read-only" {
            return Err(failure(
                "capability_denied",
                "This tool changes the environment, and this MCP client was approved for read-only access.",
            ));
        }
        Ok(())
    }
}

/// What a call bound for a linked environment checks here before it goes:
/// the caller, not the thread or project it names, which are checked there.
fn remote_check(caller: &Caller, name: &str, args: &Value) -> Result<(), Refusal> {
    match name {
        "t3_thread_send"
        | "t3_thread_interrupt"
        | "t3_thread_force_stop"
        | "t3_thread_group"
        | "t3_thread_organize"
        | "t3_thread_update"
        | "t3_workflow_stop" => caller.refuse_read_only(),
        // One tool, two rules: its reads go as they are, its changes as changes.
        "t3_thread_configure" if args.get("modelSelection").is_some() => caller.refuse_read_only(),
        "t3_thread_transfer" if args["action"] != "status" => caller.refuse_read_only(),
        "t3_pending_request" if args["action"] == "respond" => caller.refuse_read_only(),
        "t3_queue" if !matches!(args["action"].as_str(), Some("list" | "read")) => {
            caller.refuse_read_only()
        }
        "t3_thread_launch" => {
            caller.refuse_read_only()?;
            let (runtime, interaction) = caller.limits();
            match arg_str(args, "runtimeMode")? {
                None | Some("inherit") => {}
                Some(mode) => {
                    let wanted = rank(mode).ok_or_else(invalid_arguments)?;
                    if wanted > rank(runtime).unwrap_or(0) {
                        return Err(failure(
                            "runtime_mode_escalation_denied",
                            format!(
                                "Child runtime mode {mode} is broader than parent mode {runtime}."
                            ),
                        ));
                    }
                }
            }
            match arg_str(args, "interactionMode")? {
                Some("default") if interaction == "plan" => Err(failure(
                    "interaction_mode_escalation_denied",
                    "Child interaction mode default is broader than parent mode plan.",
                )),
                None | Some("default" | "plan" | "inherit") => Ok(()),
                Some(_) => Err(invalid_arguments()),
            }
        }
        "t3_project_create"
        | "t3_project_update"
        | "t3_project_delete"
        | "t3_project_clone"
        | "t3_environment_preferences_update"
        | "t3_mcp_server_update" => {
            caller.refuse_read_only()?;
            if caller.limits() != ("full-access", "default") {
                return Err(failure("capability_denied", FULL_ACCESS_REQUIRED));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Runs `name` in the linked environment `target` (`McpToolAccess.routed`
/// and `PeerForwarding.forward` in the reference). The tool's own checks hold
/// the caller here; the linked environment then holds the call to the link's
/// access, narrowed to the caller's modes, which every forwarded call carries.
pub(super) async fn forward<S: McpHost>(
    host: &Arc<S>,
    caller: &Caller,
    name: &str,
    args: &Value,
    target: &str,
) -> Outcome {
    if !SERVED_TOOLS.iter().any(|(t, _)| t["name"] == name) {
        return Err(Refusal::Rpc(-32602, format!("Tool '{name}' not found")));
    }
    callable(host.as_ref(), caller, name)?;
    if !host.linked_environments_enabled() {
        return Err(failure("capability_denied", LINKED_ENVIRONMENTS_OFF));
    }
    remote_check(caller, name, args)?;
    // Every caller here reaches the peer as the one link session, so work a
    // fenced link started never uses this environment's links.
    assert_not_linked(caller, "use this environment's links")?;
    let mut args = args.as_object().cloned().unwrap_or_default();
    args.remove("environmentId");
    // The linked environment refuses a mode above the link's access too, but as
    // "broader than parent mode", which misleads when the parent here is broader.
    if let Some(requested) = args
        .get("runtimeMode")
        .and_then(Value::as_str)
        .filter(|m| rank(m).is_some())
    {
        if let Some(link) = host.peer_link(target).filter(|l| !l.expired) {
            if link.access != "read-only" && rank(requested) > rank(&link.access) {
                return Err(failure(
                    "runtime_mode_escalation_denied",
                    format!(
                        "Linked environment \"{label}\" was linked with {access} access, so work there cannot run in {requested}. Omit runtimeMode to run it at a mode up to {access}, or link it again with broader access.",
                        label = link.label,
                        access = link.access
                    ),
                ));
            }
        }
    }
    // A pending upload lives here, so it cannot go with the call.
    if args
        .get("attachments")
        .and_then(Value::as_array)
        .is_some_and(|items| !items.is_empty())
    {
        return Err(failure(
            "invalid_request",
            "A launch in a linked environment cannot carry attachments yet.",
        ));
    }
    if name == "t3_thread_wait" {
        let timeout = match args.get("timeoutMs") {
            None | Some(Value::Null) => FORWARDED_DEFAULT_WAIT_MS,
            Some(v) => {
                let raw = v.as_f64().ok_or_else(invalid_arguments)?;
                if caller.granted.peer_link {
                    (raw as u64).clamp(1, FORWARDED_MAX_WAIT_MS)
                } else if !raw.is_finite() || raw < 1.0 {
                    return Err(failure(
                        "invalid_request",
                        format!(
                            "timeoutMs ({v}) must be between 1 and {MAX_WAIT_TIMEOUT_MS} ms for t3_thread_wait (default {DEFAULT_WAIT_TIMEOUT_MS})."
                        ),
                    ));
                } else if raw > MAX_WAIT_TIMEOUT_MS as f64 {
                    return Err(failure(
                        "invalid_request",
                        format!(
                            "timeoutMs ({v}) exceeds the {MAX_WAIT_TIMEOUT_MS} ms maximum for t3_thread_wait. Pass timeoutMs <= {MAX_WAIT_TIMEOUT_MS} (default {DEFAULT_WAIT_TIMEOUT_MS}) and call again on timeout."
                        ),
                    ));
                } else {
                    raw as u64
                }
            }
        };
        args.insert("timeoutMs".into(), json!(timeout));
    }
    let (runtime, interaction) = caller.limits();
    let sender = caller
        .thread
        .as_ref()
        .map(|thread| (thread.id.as_str(), thread.title.as_str()));
    let request = Value::Object(args);
    let mut sent = forward_as(
        host,
        target,
        name,
        request.clone(),
        &caller.request_namespace(),
        super::PeerHeaders {
            limit: format!("{runtime}/{interaction}"),
            sender: sender.map(|(id, title)| sender_thread(host.environment_id(), id, title)),
            question_cursor: None,
        },
    )
    .await?;
    if !host.thread_groups_enabled() {
        if name == "t3_thread_list" {
            if let Some(items) = sent["threads"].as_array_mut() {
                for item in items {
                    if let Some(obj) = item.as_object_mut() {
                        obj.remove("group");
                    }
                }
            }
        } else if name == "t3_thread_read" {
            if let Some(obj) = sent["thread"].as_object_mut() {
                obj.remove("group");
            }
        }
    }
    // There the thread's parent is here, so only this side can make a follow-up a task.
    if name == "t3_thread_send" {
        return delegation::remote_follow_up(host, caller, target, &request, sent).await;
    }
    Ok(sent)
}

/// Sends `name` to the linked environment `target` as `namespace` (whose retry keys are scoped
/// before they leave: two callers here reusing a key never collide there).
pub(super) async fn forward_as<S: McpHost>(
    host: &Arc<S>,
    target: &str,
    name: &str,
    args: Value,
    namespace: &str,
    headers: super::PeerHeaders,
) -> Outcome {
    let mut args = args;
    if let Some(key) = args.get("clientRequestId").and_then(Value::as_str) {
        let digest =
            <sha2::Sha256 as sha2::Digest>::digest(format!("{namespace}\n{key}").as_bytes());
        args["clientRequestId"] = json!(format!("fwd:{}", hex::encode(digest)));
    }
    let Some(call) = host.forward_tool(target.to_owned(), name.to_owned(), args, headers) else {
        return Err(failure(
            "orchestration_error",
            "This environment cannot reach linked environments.",
        ));
    };
    call.await
        .map_err(|(code, message)| Refusal::Failure(code, message))
}

/// Whether `value` is what `tool` answers, by the `outputSchema` it lists:
/// the shape the reference decodes a linked environment's answer with.
/// Extra keys are ignored, as the reference's decoding ignores them.
pub(crate) fn answer_matches(tool: &str, value: &Value) -> bool {
    TOOLS
        .as_array()
        .and_then(|tools| tools.iter().find(|t| t["name"] == tool))
        .map(|t| &t["outputSchema"])
        .is_none_or(|schema| schema.is_null() || matches_schema(schema, value))
}

fn matches_schema(schema: &Value, value: &Value) -> bool {
    if let Some(options) = schema["anyOf"].as_array() {
        if !options.iter().any(|option| matches_schema(option, value)) {
            return false;
        }
    }
    if let Some(allowed) = schema["enum"].as_array() {
        if !allowed.contains(value) {
            return false;
        }
    }
    if let Some(kind) = schema["type"].as_str() {
        let fits = match kind {
            "string" => value.is_string(),
            "boolean" => value.is_boolean(),
            "null" => value.is_null(),
            "number" => value.is_number(),
            "integer" => value.as_f64().is_some_and(|n| n.fract() == 0.0),
            "array" => value.is_array(),
            "object" => value.is_object(),
            _ => true,
        };
        if !fits {
            return false;
        }
    }
    if let Some(n) = value.as_f64() {
        if schema["minimum"].as_f64().is_some_and(|min| n < min)
            || schema["maximum"].as_f64().is_some_and(|max| n > max)
        {
            return false;
        }
    }
    if let (Some(items), Some(values)) = (schema.get("items"), value.as_array()) {
        if !values.iter().all(|v| matches_schema(items, v)) {
            return false;
        }
    }
    if let Some(object) = value.as_object() {
        let required = schema["required"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        if !required
            .iter()
            .filter_map(Value::as_str)
            .all(|key| object.contains_key(key))
        {
            return false;
        }
        if let Some(properties) = schema["properties"].as_object() {
            for (key, property) in properties {
                if let Some(v) = object.get(key) {
                    if !matches_schema(property, v) {
                        return false;
                    }
                }
            }
        }
    }
    true
}

/// Top-level arguments the tool's advertised schema does not list, named as
/// the reference names them (`advertisedArgumentsOnly`).
pub(super) fn unknown_arguments(name: &str, args: &Value) -> Result<(), Refusal> {
    const MAX_NAMED: usize = 5;
    const MAX_NAME_CHARS: usize = 64;
    let Some(object) = args.as_object() else {
        return Ok(());
    };
    let Some(tool) = tool_definition(name) else {
        return Ok(());
    };
    let accepted: Vec<&str> = tool["inputSchema"]["properties"]
        .as_object()
        .map(|p| p.keys().map(String::as_str).collect())
        .unwrap_or_default();
    let unknown: Vec<&String> = object
        .keys()
        .filter(|k| !accepted.contains(&k.as_str()))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    let named: Vec<String> = unknown
        .iter()
        .take(MAX_NAMED)
        .map(|key| {
            let cut: String = if key.chars().count() > MAX_NAME_CHARS {
                key.chars().take(MAX_NAME_CHARS).chain(['…']).collect()
            } else {
                key.to_string()
            };
            Value::String(cut).to_string()
        })
        .collect();
    let more = if unknown.len() > named.len() {
        format!(" and {} more", unknown.len() - named.len())
    } else {
        String::new()
    };
    let accepted_text = if accepted.is_empty() {
        "none".to_owned()
    } else {
        accepted.join(", ")
    };
    Err(Refusal::Rpc(
        -32602,
        format!(
            "Invalid parameters for tool '{name}': Unknown argument{} {}{more}. Accepted arguments: {accepted_text}.",
            if unknown.len() == 1 { "" } else { "s" },
            named.join(", ")
        ),
    ))
}

/// A title can be any length; the header carrying it stays well under HTTP header limits.
const SENDER_TITLE_MAX_CHARS: usize = 200;

/// `T3-Sender-Thread: <environmentId>/<threadId>/<title>`, each part encoded as
/// `encodeURIComponent` encodes it, the title cut to whole characters.
fn sender_thread(environment_id: &str, thread_id: &str, title: &str) -> String {
    const COMPONENT: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'!')
        .remove(b'~')
        .remove(b'*')
        .remove(b'\'')
        .remove(b'(')
        .remove(b')');
    let title: String = title.chars().take(SENDER_TITLE_MAX_CHARS).collect();
    [environment_id, thread_id, title.as_str()]
        .iter()
        .map(|part| percent_encoding::utf8_percent_encode(part, COMPONENT).to_string())
        .collect::<Vec<_>>()
        .join("/")
}

/// `assertNotLinked`: below full access, work a link started may not change
/// what this environment already has, nor use its links.
fn assert_not_linked(caller: &Caller, what: &str) -> Result<(), Refusal> {
    if caller.granted.peer_link && caller.granted.access != "full-access" {
        return Err(failure(
            "capability_denied",
            format!(
                "This work was started from {} through a linked environment, so it cannot {what}. A link paired with full access is not limited this way.",
                caller.granted.label
            ),
        ));
    }
    Ok(())
}

/// `McpToolAccess.writesEnvironment`: a caller that may change projects or
/// environment settings. `refused` names what linked work may not do, or
/// `None` where linked callers may.
fn writes_environment(caller: &Caller, refused: Option<&str>) -> Result<(), Refusal> {
    caller.refuse_read_only()?;
    if let Some(what) = refused {
        assert_not_linked(caller, what)?;
    }
    if caller.limits() != ("full-access", "default") {
        // A client a link holds below full access is refused naming that
        // link (`assertFullAccessNamingLink`, #30471).
        if caller.thread.is_none()
            && caller.granted.peer_link
            && caller.granted.access != "full-access"
        {
            return Err(failure(
                "capability_denied",
                format!(
                    "This work was started from {} through a linked environment, so it has that link's {} access, which is below the full access needed to change projects or environment settings. A link paired with full access is not limited this way.",
                    caller.granted.label, caller.granted.access
                ),
            ));
        }
        return Err(failure("capability_denied", FULL_ACCESS_REQUIRED));
    }
    Ok(())
}

const LINKS_OFF_HERE: &str =
    "Linked environments is off on this machine. Turn it on in Settings → Labs.";

/// `t3_environment_links`: the environments this one links to, as an agent sees them.
async fn environment_links<S: McpHost>(host: &Arc<S>, caller: &Caller) -> Outcome {
    assert_not_linked(caller, "use this environment's links")?;
    if !host.linked_environments_enabled() {
        return Err(failure("capability_denied", LINKED_ENVIRONMENTS_OFF));
    }
    let links = host
        .peer_links_listed()
        .await
        .map_err(|message| failure("orchestration_error", message))?;
    Ok(json!({
        "environmentId": host.environment_id(),
        "links": links.iter().map(|link| json!({
            "environmentId": link["environmentId"],
            "label": link["label"],
            "status": link["status"],
            "access": link["access"],
            "expiresAt": link["expiresAt"],
            "lastError": link["lastError"],
        })).collect::<Vec<_>>(),
        "notListed": "Not listed: not linked yet. Call t3_environment_link with a hint from the user's words.",
    }))
}

/// `t3_environment_unlink`: forgets a link here.
async fn environment_unlink<S: McpHost>(host: &Arc<S>, caller: &Caller, a: &Value) -> Outcome {
    let environment_id = required(a, "environmentId")?.to_owned();
    writes_environment(caller, Some("change projects or environment settings"))?;
    let (removed, ended_there) = host
        .unlink_peer_ending(&environment_id)
        .await
        .map_err(|message| failure("orchestration_error", message))?;
    Ok(json!({"environmentId": environment_id, "removed": removed, "endedThere": ended_there}))
}

/// The card id a link request gets: turn item ids are global, so the key is
/// scoped to its thread and provider session (`cardId`).
fn link_card_id(thread_id: &str, namespace: &str, key: &str) -> String {
    use crate::thread_projection::uri_component;
    format!(
        "turn-item:link-request:{}:{}:{}",
        uri_component(thread_id),
        uri_component(namespace),
        uri_component(key)
    )
}

/// What a retry hears: the card's outcome, without anything the user typed.
fn link_card_result(card: &Value) -> Value {
    let target = card["url"]
        .as_str()
        .or(card["environmentId"].as_str())
        .unwrap_or("a machine");
    match card["linkStatus"].as_str() {
        Some("linked") => json!({
            "status": "linked",
            "environmentId": card["linkedEnvironmentId"],
            "label": card["linkedLabel"].as_str().unwrap_or(target),
            "access": card["linkedAccess"],
        }),
        Some("failed") => json!({
            "status": "failed",
            "message": card["failure"].as_str().unwrap_or("The link could not be made."),
        }),
        Some(status @ ("declined" | "cancelled")) => json!({"status": status}),
        _ => json!({"status": "pending", "turnItemId": card["id"]}),
    }
}

/// `t3_environment_link` (`PeerLinkRequests.request`): shows a link card in
/// the calling thread and returns at once; the answer reaches the agent as a
/// notification.
async fn environment_link<S: McpHost>(host: &Arc<S>, caller: &Caller, a: &Value) -> Outcome {
    let url = arg_str(a, "url")?.map(str::to_owned);
    let environment_id = arg_str(a, "environmentId")?.map(str::to_owned);
    let hint = arg_str(a, "hint")?.map(str::to_owned);
    let reason = arg_str(a, "reason")?.unwrap_or_default().to_owned();
    let key = arg_str(a, "clientRequestId")?.map(str::to_owned);
    let requested_access = match arg_str(a, "requestedAccess")? {
        None => None,
        Some(
            access @ ("read-only" | "approval-required" | "auto-accept-edits" | "auto"
            | "full-access"),
        ) => Some(access.to_owned()),
        Some(_) => return Err(invalid_arguments()),
    };
    writes_environment(caller, Some("change projects or environment settings"))?;
    let (Some(thread), Some(scope)) = (caller.thread.as_ref(), caller.granted.thread.as_ref())
    else {
        return Err(failure(
            "thread_credential_required",
            "t3_environment_link acts as the calling T3 thread, so it needs an agent running inside T3 Code. This MCP client signed in from outside a thread.",
        ));
    };
    if !host.linked_environments_enabled() {
        return Err(failure("capability_denied", LINKS_OFF_HERE));
    }
    if url.is_some() && environment_id.is_some() {
        return Err(failure(
            "invalid_request",
            "Pass either environmentId or url, not both. Pass neither to let the user pick the machine.",
        ));
    }
    let namespace = caller.request_namespace();
    // A machine already linked needs no card: the agent can use it now.
    if let Some(id) = &environment_id {
        if let Some(link) = host.peer_link(id).filter(|l| !l.expired) {
            if let Some(key) = &key {
                // A card still waiting for this key is answered by the link.
                let card_id = link_card_id(&thread.id, &namespace, key);
                let pending = {
                    let store = host.control_state().store.read().await;
                    store
                        .threads
                        .get(&thread.id)
                        .and_then(|t| {
                            t.link_requests
                                .iter()
                                .find(|c| c["id"] == card_id.as_str())
                                .cloned()
                        })
                        .filter(|card| card["linkStatus"] == "pending")
                };
                if let Some(card) = pending {
                    let mut command =
                        card_command(&card, &format!("link-request:{card_id}:linked-on-retry"));
                    command["linkStatus"] = json!("linked");
                    command["linkedEnvironmentId"] = json!(id);
                    command["linkedLabel"] = json!(link.label);
                    command["linkedAccess"] = json!(link.access);
                    host.dispatch(command).await.map_err(|error| {
                        failure(
                            "orchestration_error",
                            format!(
                                "Could not close the link request: {}",
                                dispatch_message(&error)
                            ),
                        )
                    })?;
                }
            }
            return Ok(
                json!({"status": "linked", "environmentId": id, "label": link.label, "access": link.access}),
            );
        }
    }
    let key = key.unwrap_or_else(|| crate::platform::uuid_v4().to_string());
    let card_id = link_card_id(&thread.id, &namespace, &key);
    let run = {
        let store = host.control_state().store.read().await;
        let current = store
            .threads
            .get(&thread.id)
            .ok_or_else(calling_thread_missing)?;
        if let Some(card) = current
            .link_requests
            .iter()
            .find(|c| c["id"] == card_id.as_str())
        {
            return Ok(link_card_result(card));
        }
        // The card shows in, and is answered from, the caller's running turn.
        current
            .runs
            .iter()
            .rev()
            .find(|run| run.status == "running")
            .filter(|_| thread.provider_instance_id == scope.provider_instance_id)
            .and_then(|run| {
                current
                    .provider_run_ids(run)
                    .map(|ids| (run.id.to_string(), ids.root_node))
            })
    };
    let Some((run_id, node_id)) = run else {
        return Err(failure(
            "parent_not_active",
            "Asking to link an environment requires an active run owned by this MCP provider session.",
        ));
    };
    let mut command = json!({
        "type": "link_request.record",
        "commandId": format!(
            "command:mcp:{}:link-pending:{}",
            crate::thread_projection::uri_component(&namespace),
            crate::thread_projection::uri_component(&key)
        ),
        "threadId": thread.id,
        "runId": run_id,
        "nodeId": node_id,
        "turnItemId": card_id,
        "reason": reason,
        "linkStatus": "pending",
    });
    for (field, value) in [
        ("url", &url),
        ("environmentId", &environment_id),
        ("hint", &hint),
        ("requestedAccess", &requested_access),
    ] {
        if let Some(value) = value {
            command[field] = json!(value);
        }
    }
    host.dispatch(command).await.map_err(|error| {
        failure(
            "orchestration_error",
            format!(
                "Could not record the link request: {}",
                dispatch_message(&error)
            ),
        )
    })?;
    Ok(json!({"status": "pending", "turnItemId": card_id}))
}

/// A `link_request.record` command that repeats `card` as it was asked.
pub(crate) fn card_command(card: &Value, command_id: &str) -> Value {
    let mut command = json!({
        "type": "link_request.record",
        "commandId": command_id,
        "threadId": card["threadId"],
        "runId": card["runId"],
        "nodeId": card["nodeId"],
        "turnItemId": card["id"],
        "reason": card["reason"],
        "linkStatus": card["linkStatus"],
    });
    for field in ["url", "environmentId", "label", "hint", "requestedAccess"] {
        if !card[field].is_null() {
            command[field] = card[field].clone();
        }
    }
    command
}

#[cfg(test)]
mod sender_tests {
    use super::*;

    #[test]
    fn lists_the_served_tools_with_the_reference_definitions() {
        let reference: Value = serde_json::from_str(include_str!("tools.json")).unwrap();
        let listed: Vec<&Value> = SERVED_TOOLS.iter().map(|(tool, _)| tool).collect();
        assert_eq!(listed.len(), SERVED.len());
        for tool in listed {
            let name = tool["name"].as_str().unwrap();
            assert!(
                matches!(
                    reference["listedTo"][name].as_str(),
                    Some(
                        "everyone"
                            | LINKS_ONLY
                            | "linkedCallersOnly"
                            | "hiddenFromOutsideClients"
                            | "hiddenFromSubagents"
                            | "hiddenWithoutForge"
                            | "hiddenFromThreads"
                            | "hiddenWithoutBackgroundWait"
                            | "hiddenWhileFeedbackOff"
                            | "hiddenWhileHomeWidgetsOff"
                            | "hiddenWhileThreadGroupsOff",
                    )
                ),
                "{name} needs listing by caller"
            );
            assert!(reference["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t == tool));
        }
    }

    #[test]
    fn the_sender_header_encodes_as_encode_uri_component_does() {
        // Expected values from Node's encodeURIComponent.
        assert_eq!(
            sender_thread("env-1", "thread:a/b", "Fix (it) — naïve 🚀 * ~ !' 100%"),
            "env-1/thread%3Aa%2Fb/Fix%20(it)%20%E2%80%94%20na%C3%AFve%20%F0%9F%9A%80%20*%20~%20!'%20100%25"
        );
        let header = sender_thread("e", "t", &"é".repeat(250));
        assert_eq!(header.len(), "e/t/".len() + 1200);
    }
}

#[cfg(test)]
mod catalogue_tests {
    use super::*;

    #[test]
    fn agent_reads_keep_non_default_fields_and_details_at_the_live_edge() {
        let page = json!({
            "thread":{"threadId":"t","title":"Parent","link":"link","itemCount":5,"status":"running"},
            "hasMore":false,
            "items":[
                {"itemId":"n","type":"notification","sourceThreadId":"t","visibility":"local",
                 "createdBy":null,"creationSource":null,"messageId":null,"title":null,
                 "textTruncated":false,"status":"completed","text":"Subagent finished"},
                {"sourceThreadId":"child","visibility":"inherited","title":"Shell",
                 "status":"running","textTruncated":true,"nextTextOffset":12,
                 "commandInput":"pwd","text":"$ pwd"}
            ]
        });
        let mut latest = page.clone();
        agent_thread_read_page("t", &json!({"afterPosition":3}), &mut latest);
        assert_eq!(latest["thread"], page["thread"]);
        assert_eq!(
            latest["items"][0],
            json!({
                "itemId":"n","type":"notification","text":"Subagent finished"
            })
        );
        let mut child = page["items"][1].clone();
        child.as_object_mut().unwrap().remove("text");
        assert_eq!(latest["items"][1], child);
        for input in [
            json!({"itemId":"n"}),
            json!({"beforePosition":4}),
            json!({"afterPosition":0}),
        ] {
            let mut detail = page.clone();
            detail["hasMore"] = json!(true);
            agent_thread_read_page("t", &input, &mut detail);
            assert_eq!(
                detail["thread"],
                json!({"threadId":"t","title":"Parent","link":"link"})
            );
        }
    }

    #[test]
    fn capabilities_scan_only_missing_folder_catalogues_unless_refreshed() {
        let providers = json!([
            {"instanceId":"c", "driver":"codex", "enabled":true, "models":[1]},
            {"instanceId":"o", "driver":"opencode", "enabled":true, "models":[2],
             "workspaceSnapshots":[{"cwd":"a","models":[3]}, {"cwd":"b","models":[]}]},
            {"instanceId":"g", "driver":"githubCopilot", "enabled":true},
            {"instanceId":"off", "driver":"opencode", "enabled":false}
        ]);
        assert_eq!(capability_scans(&providers, "a", false), ["g"]);
        assert_eq!(capability_scans(&providers, "c", false), ["o", "g"]);
        assert_eq!(capability_scans(&providers, "a", true), ["c", "o", "g"]);
        let scoped = workspace_providers(providers.clone(), Some("a"));
        assert_eq!(scoped[0]["models"], json!([1]));
        assert_eq!(scoped[1]["models"], json!([3]));
        assert_eq!(
            workspace_providers(providers.clone(), Some("b"))[1]["models"],
            json!([])
        );
        assert_eq!(workspace_providers(providers.clone(), None), providers);
    }

    #[test]
    fn a_catalogue_lists_current_and_pinned_models_and_counts_the_rest() {
        let models: Vec<Value> = (0..12)
            .map(|i| json!({"slug": format!("m{i}"), "name": format!("M{i}"), "isLegacy": i >= 10}))
            .collect();
        let provider = json!({"instanceId": "cursor", "driver": "cursor", "displayName": "Cursor", "models": models});
        let (listed, omitted) =
            capability_models(&provider, &Value::Null, &[], |m| m["slug"] == "m11");
        // The first eight current models, and the pinned legacy one.
        let slugs: Vec<&str> = listed.iter().filter_map(|m| m["slug"].as_str()).collect();
        assert_eq!(
            slugs,
            ["m0", "m1", "m2", "m3", "m4", "m5", "m6", "m7", "m11"]
        );
        assert_eq!(omitted, 3);
        // A full-catalogue driver lists every current model.
        let codex = json!({"instanceId": "codex", "driver": "codex", "models": provider["models"]});
        assert_eq!(capability_models(&codex, &Value::Null, &[], |_| false).1, 2);
        // A term that names the provider lists as usual; one that names models filters.
        let terms = vec!["cursor".to_owned()];
        assert_eq!(
            capability_models(&provider, &Value::Null, &terms, |_| false).1,
            4
        );
        let terms = vec!["m1".to_owned()];
        let (found, rest) = capability_models(&provider, &Value::Null, &terms, |_| false);
        assert_eq!(found.len(), 3);
        assert_eq!(rest, 0);
        // Hidden models drop out; the preferred order comes first.
        let prefs = json!({"hiddenModels": ["m0"], "modelOrder": ["m5"]});
        let (ordered, _) = capability_models(&provider, &prefs, &[], |_| false);
        assert_eq!(ordered[0]["slug"], "m5");
        assert!(ordered.iter().all(|m| m["slug"] != "m0"));
    }
}

#[cfg(test)]
mod pull_request_tests {
    use super::*;

    #[test]
    fn a_thread_shows_its_open_pull_requests_watched_first_without_dismissed_ones() {
        let link = |number: u64, source: &str, state: Option<&str>, updated: &str| {
            json!({"host": "GitHub.com", "repository": "Example/Repo", "number": number,
                "url": format!("https://github.com/Example/Repo/pull/{number}"), "source": source,
                "linkedAt": "2026-01-01T00:00:00.000Z",
                "snapshot": state.map(|s| json!({"state": s, "updatedAt": updated}))})
        };
        let mut watched = link(4, "manual", Some("open"), "2026-01-02T00:00:00.000Z");
        watched["watch"] = json!({"startedAt": "2026-01-03T00:00:00.000Z"});
        let links = json!([
            link(1, "manual", Some("open"), "2026-01-05T00:00:00.000Z"),
            link(2, "created", Some("merged"), "2026-01-06T00:00:00.000Z"),
            link(
                3,
                "stack-dismissed",
                Some("open"),
                "2026-01-07T00:00:00.000Z"
            ),
            watched,
        ]);
        let (shown, linked, open) = thread_pull_requests(&links);
        assert_eq!((linked, open), (3, 2));
        assert_eq!(
            shown,
            vec![
                json!({"host": "github.com", "repository": "Example/Repo", "number": 4,
                    "url": "https://github.com/Example/Repo/pull/4", "source": "manual",
                    "state": "open", "watching": true,
                    "watchStartedAt": "2026-01-03T00:00:00.000Z"}),
                json!({"host": "github.com", "repository": "Example/Repo", "number": 1,
                    "url": "https://github.com/Example/Repo/pull/1", "source": "manual",
                    "state": "open", "watching": false, "watchStartedAt": null}),
            ]
        );
    }
}

#[cfg(test)]
mod send_mode_tests {
    use super::*;

    fn projection(turn_status: &str) -> Value {
        json!({
            "runs": [
                {"id": "run:1", "ordinal": 1, "status": "completed", "activeAttemptId": "attempt:1"},
                {"id": "run:2", "ordinal": 2, "status": "running", "activeAttemptId": "attempt:2"},
                {"id": "run:3", "ordinal": 3, "status": "queued", "activeAttemptId": null,
                 "userMessageId": "message:3"},
            ],
            "providerTurns": [
                {"runAttemptId": "attempt:1", "status": "completed"},
                {"runAttemptId": "attempt:2", "status": turn_status},
            ],
            "messages": [
                {"id": "message:3", "createdBy": "agent", "senderThreadId": "thread:sender"},
            ],
        })
    }

    #[test]
    fn only_a_run_whose_provider_turn_runs_can_be_steered() {
        assert_eq!(
            steerable_run(&projection("running")).as_deref(),
            Some("run:2")
        );
        assert_eq!(steerable_run(&projection("completed")), None);
        assert_eq!(steerable_run(&json!({"runs": []})), None);
    }

    #[test]
    fn an_automatic_send_waits_behind_its_own_queued_message_only() {
        let queued = projection("running");
        assert!(own_queued_message(&queued, Some("thread:sender")));
        assert!(!own_queued_message(&queued, Some("thread:other")));
        assert!(!own_queued_message(&queued, None));
    }

    #[test]
    fn a_send_reports_how_it_reached_the_thread() {
        let queued = json!({"status": "queued"});
        let running = json!({"status": "running"});
        assert_eq!(delivery("steer", true, &running), "steered");
        assert_eq!(delivery("auto", true, &running), "steered");
        assert_eq!(delivery("restart", true, &running), "restarted");
        assert_eq!(delivery("restart", false, &queued), "restarted");
        assert_eq!(delivery("queue", false, &queued), "queued");
        assert_eq!(delivery("auto", false, &running), "started");
        assert_eq!(delivery("steer", false, &running), "started");
        assert_eq!(delivery("steer", false, &queued), "queued");
    }
}

#[cfg(test)]
mod lazy_list_tests {
    use super::*;
    use crate::stored_projection::HYDRATIONS;

    /// A server whose store holds `count` threads read lazily from a
    /// `statev2.sqlite`, as on a large shared database.
    async fn lazy_server(
        count: usize,
    ) -> (tempfile::TempDir, tempfile::TempDir, Arc<crate::AppState>) {
        let (db_home, conn) = crate::statev2::seeded_for_tests(count);
        let data = tempfile::tempdir().unwrap();
        let state = crate::AppState::new(data.path(), Vec::new()).await.unwrap();
        crate::statev2::load_into(&conn, &mut *state.control.store.write().await).unwrap();
        (db_home, data, state)
    }

    #[test]
    fn agent_list_rows_remove_only_redundant_and_empty_fields() {
        let thread = json!({"threadId":"t","projectId":"p","latestRunId":"r","settled":true,"settledAt":"time","interactionMode":"default","pendingBackgroundTasks":[],"blockedOnThreadWait":false,"pinned":true,"pullRequestCount":1,"parentThreadId":null});
        assert_eq!(
            agent_thread_list_row(thread.clone(), Some("p")),
            json!({"threadId":"t","settledAt":"time","pinned":true,"pullRequestCount":1})
        );
        assert_eq!(agent_thread_list_row(thread, None)["projectId"], "p");
        let project = json!({"id":"p","title":"Test","workspaceRoot":"repo","repositoryIdentity":{"canonicalKey":"org/repo","locator":"private"},"trackedFolders":[],"pinnedAt":"time","defaultModelSelection":"model"});
        assert_eq!(
            agent_project_row(&project),
            json!({"id":"p","title":"Test","workspaceRoot":"repo","repositoryIdentity":{"canonicalKey":"org/repo"},"pinnedAt":"time"})
        );
        let option = capability_option(
            &json!({"id":"effort","type":"select","options":[{"id":"medium"},{"id":"ultra"}],"promptInjectedValues":["ultra"]}),
        );
        assert_eq!(option["values"], json!(["medium"]));
    }

    fn client() -> Caller {
        Caller {
            granted: crate::mcp_oauth::McpAccess {
                access: "full-access".into(),
                peer_link: false,
                session_id: "test".into(),
                label: "test".into(),
                thread: None,
                link_expires_ms: None,
            },
            runtime_limit: None,
            plan_only: false,
            thread: None,
            origin: None,
            question_cursor: None,
            tool_exposure: ToolExposureMode::Full,
        }
    }

    fn partial_threads(state: &crate::AppState) -> usize {
        state
            .control
            .store
            .try_read()
            .unwrap()
            .threads
            .values()
            .filter(|t| t.stored.as_ref().is_some_and(|s| s.needs_read()))
            .count()
    }

    /// Listing every project's threads reads whole only the page it answers
    /// with, not every thread. It once summarized each thread before paging:
    /// on a 33 GB database, five minutes and 20 GB, holding the store.
    #[tokio::test(flavor = "current_thread")]
    async fn listing_all_threads_reads_only_the_page_whole() {
        let (_db, _data, state) = lazy_server(60).await;
        let total = partial_threads(&state);
        assert_eq!(total, 60);
        HYDRATIONS.with(|count| count.set(0));
        let listed = call(
            &state,
            &client(),
            "t3_thread_list",
            &json!({"allProjects": true, "includeSubagents": true, "limit": 5}),
        )
        .await
        .unwrap_or_else(|_| panic!("t3_thread_list failed"));
        assert_eq!(listed["threads"].as_array().unwrap().len(), 5);
        assert!(listed["total"].as_u64().unwrap() >= 5);
        assert!(
            HYDRATIONS.with(|count| count.get()) <= 5,
            "read {} threads whole for a page of 5",
            HYDRATIONS.with(|count| count.get())
        );
        // Newest first, as before: by creation time, then id.
        let created: Vec<&str> = listed["threads"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["createdAt"].as_str().unwrap())
            .collect();
        assert!(
            created.windows(2).all(|pair| pair[0] >= pair[1]),
            "{created:?}"
        );
        // A status filter is answered from the threads' runs, still without
        // reading the threads whole.
        HYDRATIONS.with(|count| count.set(0));
        let completed = call(
            &state,
            &client(),
            "t3_thread_list",
            &json!({"allProjects": true, "statuses": ["completed"], "limit": 3}),
        )
        .await
        .unwrap_or_else(|_| panic!("t3_thread_list failed"));
        assert!(HYDRATIONS.with(|count| count.get()) <= 3);
        for thread in completed["threads"].as_array().unwrap() {
            assert_eq!(thread["status"], "completed");
        }
    }

    /// A call that reads many threads whole does not keep them: past
    /// `CALL_READS_KEPT`, they are released as it returns.
    #[tokio::test(flavor = "current_thread")]
    async fn a_call_that_reads_many_threads_whole_does_not_keep_them() {
        let (_db, _data, state) = lazy_server(80).await;
        let listed = call(
            &state,
            &client(),
            "t3_thread_list",
            &json!({"allProjects": true, "includeSubagents": true, "limit": 80}),
        )
        .await
        .unwrap_or_else(|_| panic!("t3_thread_list failed"));
        assert!(
            listed["threads"].as_array().unwrap().len()
                > crate::projection_eviction::CALL_READS_KEPT
        );
        // Every thread without a run going is slim again.
        let busy = state
            .control
            .store
            .read()
            .await
            .threads
            .values()
            .filter(|t| {
                t.runs.iter().any(|run| {
                    !matches!(
                        run.status.as_str(),
                        "completed" | "failed" | "cancelled" | "interrupted" | "rolled_back"
                    )
                })
            })
            .count();
        assert_eq!(partial_threads(&state), 80 - busy);
    }
}

/// Listing every thread of a large database end to end:
/// `cargo test --release --lib thread_list_on_a_large_database -- --ignored --nocapture`.
/// 2,000 threads read lazily from a `statev2.sqlite`, each with 32 command
/// items of 4 KB of output (about 300 MB of turn items), then `t3_thread_list`
/// across all projects with no limit, through the MCP tool call. It must
/// answer within a second and keep the server's memory within 200 MB of what
/// it was. Reading every thread whole, as the list once did, takes the whole
/// database into memory (21 GB on a real one).
#[cfg(test)]
mod large_list_check {
    use super::*;

    fn rss_kb() -> u64 {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status
                    .lines()
                    .find(|line| line.starts_with("VmRSS"))
                    .and_then(|line| line.split_whitespace().nth(1)?.parse().ok())
            })
            .unwrap_or(0)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore]
    async fn thread_list_on_a_large_database() {
        let threads = std::env::var("T3CODE_LARGE_LIST_THREADS")
            .ok()
            .and_then(|n| n.parse().ok())
            .unwrap_or(2000);
        let seeding = std::time::Instant::now();
        let (_db, conn) = crate::statev2::seeded_wide_for_tests(threads, 32, 4096);
        let data = tempfile::tempdir().unwrap();
        let state = crate::AppState::new(data.path(), Vec::new()).await.unwrap();
        crate::statev2::load_into(&conn, &mut *state.control.store.write().await).unwrap();
        drop(conn);
        eprintln!(
            "{threads} threads seeded and loaded in {:.1} s",
            seeding.elapsed().as_secs_f64()
        );
        let caller = Caller {
            granted: crate::mcp_oauth::McpAccess {
                access: "full-access".into(),
                peer_link: false,
                session_id: "large-list".into(),
                label: "large-list".into(),
                thread: None,
                link_expires_ms: None,
            },
            runtime_limit: None,
            plan_only: false,
            thread: None,
            origin: None,
            question_cursor: None,
            tool_exposure: ToolExposureMode::Full,
        };
        let before = rss_kb();
        let started = std::time::Instant::now();
        let listed = call(
            &state,
            &caller,
            "t3_thread_list",
            &json!({"allProjects": true, "includeSubagents": true}),
        )
        .await
        .unwrap_or_else(|_| panic!("t3_thread_list failed"));
        let took = started.elapsed();
        let grew_mb = rss_kb().saturating_sub(before) / 1024;
        eprintln!(
            "t3_thread_list over {} threads: {} listed in {:.0} ms, RSS grew {grew_mb} MB",
            listed["total"],
            listed["threads"].as_array().map_or(0, Vec::len),
            took.as_secs_f64() * 1000.0
        );
        assert_eq!(listed["total"].as_u64(), Some(threads as u64));
        assert!(took < std::time::Duration::from_secs(1), "took {took:?}");
        assert!(grew_mb < 200, "RSS grew {grew_mb} MB");
    }

    #[test]
    fn peer_question_cursor_tracks_only_active_live_requests() {
        assert_eq!(question_digest(&[]), "ec35c3659743dc6b");
        assert_eq!(
            question_digest(&["a".into(), "🦀".into()]),
            "66091adad69de927"
        );
        let projection = json!({"nodes":[{"id":"n","runId":"active"},{"id":"other","runId":"queued"}],
            "runtimeRequests":[{"id":"b","nodeId":"n","status":"pending","kind":"user_input","responseCapability":{"type":"live"}},
             {"id":"a","nodeId":"other","status":"pending","kind":"user_input","responseCapability":{"type":"live"}},
             {"id":"c","nodeId":"n","status":"resolved","kind":"user_input","responseCapability":{"type":"live"}}]});
        assert_eq!(
            blocking_questions(&projection, &["active".to_owned()].into()),
            vec!["b"]
        );
    }

    #[test]
    fn delegated_work_result_ignores_unawaited_command_and_holds_on_awaited_or_subagent() {
        let anchor = json!({
            "id": "run:1",
            "ordinal": 1,
            "status": "completed",
            "startedAt": "2026-01-01T00:00:00.000Z",
            "completedAt": "2026-01-01T00:00:01.000Z",
        });
        let proj_unawaited = json!({
            "runs": [anchor],
            "messages": [],
            "subagents": [],
            "providerThreads": [{
                "pendingBackgroundTasks": [
                    {"taskId": "cmd-1", "kind": "command", "runId": "run:1"},
                    {"taskId": "mon-1", "kind": "monitor", "runId": "run:1"},
                ]
            }]
        });
        let settled = delegated_work_result(&proj_unawaited, &anchor, true, None, |_| false);
        assert_eq!(
            settled.as_ref().and_then(|r| r["id"].as_str()),
            Some("run:1"),
            "unawaited command/monitor tasks must not block delegated wait"
        );

        let proj_awaited = json!({
            "runs": [anchor],
            "messages": [],
            "subagents": [],
            "providerThreads": [{
                "pendingBackgroundTasks": [
                    {"taskId": "cmd-2", "kind": "command", "awaited": true, "runId": "run:1"},
                ]
            }]
        });
        assert!(
            delegated_work_result(&proj_awaited, &anchor, true, None, |_| false).is_none(),
            "awaited command task must hold completion"
        );

        let proj_subagent = json!({
            "runs": [anchor],
            "messages": [],
            "subagents": [],
            "providerThreads": [{
                "pendingBackgroundTasks": [
                    {"taskId": "sub-1", "kind": "subagent", "runId": "run:1"},
                ]
            }]
        });
        assert!(
            delegated_work_result(&proj_subagent, &anchor, true, None, |_| false).is_none(),
            "background subagent task must hold completion"
        );

        // An unrelated later user run with a pending restart continuation must
        // not block a run-scoped wait on run:1.
        let proj_dropped_later = json!({
            "runs": [
                anchor,
                {
                    "id": "run:2",
                    "ordinal": 2,
                    "status": "completed",
                    "startedAt": "2026-01-01T00:00:05.000Z",
                    "completedAt": "2026-01-01T00:00:06.000Z",
                }
            ],
            "messages": [
                {"id": "m2", "role": "user", "createdBy": "user", "runId": "run:2"}
            ],
            "subagents": [],
            "providerThreads": []
        });
        let kept_only = delegated_work_result(&proj_dropped_later, &anchor, true, None, |ids| {
            ids.contains("run:2")
        });
        assert_eq!(
            kept_only.as_ref().and_then(|r| r["id"].as_str()),
            Some("run:1"),
            "dropped later user runs must not hold run-scoped continuation checks"
        );

        // Multi-hop restart continuation chain resolves to the latest continuation run.
        let chain = vec![
            json!({"id": "run:1", "ordinal": 1, "status": "cancelled"}),
            json!({"id": "run:2", "ordinal": 2, "status": "failed", "restartContinuationOfRunId": "run:1"}),
            json!({"id": "run:3", "ordinal": 3, "status": "completed", "restartContinuationOfRunId": "run:2"}),
        ];
        let followed = latest_restart_continuation(&chain, &chain[0]);
        assert_eq!(followed["id"], "run:3");
        assert_eq!(followed["status"], "completed");

        // Real projected Ferrum runs (with distinct internal UUIDs vs wire IDs)
        // must connect via projected `restartContinuationOfRunId`.
        let mut thread = crate::store::Thread::from_stored(
            json!({"thread": {"id": "thread:proj-cont", "projectId": "project:1", "title": "Cont"}}),
            Some("/tmp"),
        );
        let u1 = uuid::Uuid::new_v4();
        let u2 = uuid::Uuid::new_v4();
        let w1 = "run:thread:thread%3Aproj-cont:ordinal:1";
        let w2 = "run:thread:thread%3Aproj-cont:ordinal:2";
        let mk_run = |id: uuid::Uuid,
                      wire: &str,
                      status: &str,
                      ordinal: u64,
                      cont_of: Option<uuid::Uuid>| crate::Run {
            id,
            thread_id: "thread:proj-cont".into(),
            provider: "codex".into(),
            status: status.into(),
            started_at: ordinal * 1_000,
            finished_at: Some(ordinal * 1_000 + 500),
            error: None,
            user_message_id: Some(format!("m{ordinal}")),
            queue_held: false,
            restart_cut: None,
            restart_continuation_of: cont_of,
            requeued_at: None,
            background_work: vec![],
            continuation: None,
            resend_owed: false,
            resends: 0,
            wire_id: Some(wire.into()),
            driver: Some("codex".into()),
            model_selection: None,
            output_schema: None,
            fresh_context: false,
            ordinal: Some(ordinal as u32),
            cancelled_in_queue: false,
            steering_restarts: 0,
        };
        thread.runs.push(mk_run(u1, w1, "cancelled", 1, None));
        thread.runs.push(mk_run(u2, w2, "completed", 2, Some(u1)));
        thread.stored = None;
        let proj = thread.projection();
        let proj_runs = runs(&proj);
        assert_eq!(proj_runs.len(), 2);
        assert_eq!(proj_runs[1]["restartContinuationOfRunId"], w1);
        let followed_proj = latest_restart_continuation(&proj_runs, &proj_runs[0]);
        assert_eq!(followed_proj["id"], w2);
        assert_eq!(followed_proj["status"], "completed");
    }
}

//! Claude turns over the Claude Code CLI's stream-json protocol, the one the
//! Claude Agent SDK speaks and the reference's Claude adapter runs through.
use super::requests;
use super::{
    cancelled, claude_crashed, next_response, program, sleep_until, Cli, Direction, Launch,
    Protocol, Sink, TurnEnd,
};
use crate::mcp_gateway::relay::{
    claude_mcp_sign_in_notice, claude_mcp_status_needs_sign_in, GatewaySignIn,
};
use crate::workspace::provider::{
    mcp_variable_record, PlanStep, ProviderFailure, ProviderItem, ProviderTurn, RuntimeResponse,
    ThreadDisposition, TokenUsage, TurnStatus, CLAUDE_AGENT,
};
use crate::workspace::{ProviderEvent, TurnSpec};
use futures_util::FutureExt;
use indexmap::IndexMap;
use serde_json::{json, Value};

/// A T3 tool such as `request_secret` can wait an hour; Claude's MCP timeout stays above that.
const T3_MCP_TOOL_TIMEOUT_MS: u64 = 65 * 60 * 1000;

/// Whether the turn's CLI gets any MCP servers (T3's or the user's).
fn has_mcp(provider: &ProviderTurn) -> bool {
    provider.mcp.is_some() || !provider.mcp_servers.is_empty()
}

/// What the thread's kept CLI was launched with, as far as MCP servers go: a
/// changed route must start a new CLI, since `setMcpServers` runs once per
/// CLI.
fn claude_mcp_launch_key(provider: &ProviderTurn) -> Value {
    json!({
        "endpoint": provider.mcp.as_ref().map(|mcp| (&mcp.url, &mcp.authorization)),
        "servers": provider.mcp_servers,
        "fingerprint": provider.mcp_fingerprint,
        "feedback": provider.agent_feedback,
    })
}

/// The servers `setMcpServers` sends: T3's own endpoint and the user's
/// effective servers, as the reference's `claudeMcpQueryOverrides` builds
/// them. A gateway-routed server holds only T3's `/mcp/up/<name>` URL and the
/// session's own bearer.
fn claude_mcp_servers(provider: &ProviderTurn) -> Option<Value> {
    let mut servers = serde_json::Map::new();
    if let Some(mcp) = &provider.mcp {
        servers.insert(
            "t3-code".into(),
            json!({
                "type": "http",
                "url": mcp.url,
                "headers": {"Authorization": mcp.authorization},
                "timeout": T3_MCP_TOOL_TIMEOUT_MS,
            }),
        );
    }
    for server in &provider.mcp_servers {
        servers.insert(
            server.name.clone(),
            claude_mcp_server_entry(&server.transport),
        );
    }
    (!servers.is_empty()).then_some(Value::Object(servers))
}

fn claude_mcp_server_entry(transport: &Value) -> Value {
    let record = |variables: &Value| -> Value {
        Value::Object(
            mcp_variable_record(variables)
                .into_iter()
                .map(|(name, value)| (name, Value::String(value)))
                .collect(),
        )
    };
    if transport["type"] == "stdio" {
        return json!({
            "type": "stdio",
            "command": transport["command"].as_str().unwrap_or_default(),
            "args": transport["args"].as_array().cloned().unwrap_or_default(),
            "env": record(&transport["env"]),
        });
    }
    let mut entry = json!({
        "type": "http",
        "url": transport["url"].as_str().unwrap_or_default(),
        "headers": record(&transport["headers"]),
    });
    if let Some(oauth) = transport["oauth"].as_object() {
        if let Some(client_id) = oauth.get("clientId").and_then(Value::as_str) {
            let mut client = serde_json::Map::new();
            client.insert("clientId".into(), json!(client_id));
            if let Some(secret) = oauth
                .get("clientSecret")
                .and_then(|secret| secret["value"].as_str().or_else(|| secret.as_str()))
                .filter(|secret| !secret.is_empty())
            {
                client.insert("clientSecret".into(), json!(secret));
            }
            entry["oauth"] = Value::Object(client);
        }
    }
    entry
}
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// The Claude Agent SDK release the reference runs Claude Code through.
const CLAUDE_AGENT_SDK_VERSION: &str = crate::workspace::provider::CLAUDE_AGENT_SDK_VERSION;

/// How long an interrupted turn may take to report that it stopped.
const INTERRUPT_GRACE: Duration = Duration::from_secs(5);
/// What Claude Code prints when `--resume` names a session it does not have.
const CONVERSATION_NOT_FOUND: &str = "No conversation found with session ID:";

/// The PATH a Claude CLI starts with: the login-shell and instance
/// environment, with Claude's vendor install directory appended so a CLI
/// installed after the server started resolves without a shell restart.
fn vendor_path(spec: &TurnSpec, extra_env: &[(String, String)]) -> Option<(String, String)> {
    let mut env = crate::provider_status::base_env(&spec.env);
    env.extend(extra_env.iter().cloned());
    crate::provider_install::claude::with_vendor_path(&env)
        .into_iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("PATH"))
}

pub(super) async fn run(
    spec: TurnSpec,
    provider: ProviderTurn,
    cancel: oneshot::Receiver<()>,
    mut responses: mpsc::UnboundedReceiver<RuntimeResponse>,
    sink: Sink,
    sessions: std::sync::Arc<super::claude_sessions::Sessions>,
    gateway_sign_in: std::sync::Arc<GatewaySignIn>,
) {
    let mut cancel = Some(cancel);
    let mut resume = provider.resume.clone().filter(|id| !id.is_empty());
    let mut spec = spec;
    if let Some(id) = resume.clone() {
        // A session Claude Code said it no longer has, or whose saved
        // transcript holds no conversation, cannot be resumed: the turn starts
        // a fresh session with the thread's recovered context, as the
        // reference's resumeThread fails into its resume fallback. A running
        // CLI holds its session even before saving it.
        if !sessions.holds(&id)
            && (sessions.is_missing(&id)
                || !sessions.take_retained_context(&id)
                    && matches!(
                        transcript_state(&spec, &provider, &id).await,
                        Transcript::Empty | Transcript::Missing
                    ))
        {
            resume = None;
            if let Some(prompt) = provider.recovery_prompt.clone() {
                spec.prompt = prompt;
            }
        }
    }
    // A fork's first turn continues the source's session under a new id when
    // Claude Code has its conversation (the reference's native fork), else
    // starts fresh with the source's history (its portable fallback).
    let mut fork = false;
    if let Some(source) = provider.fork_session.clone().filter(|_| resume.is_none()) {
        if transcript_state(&spec, &provider, &source).await == Transcript::Conversation {
            resume = Some(source);
            fork = true;
        } else if let Some(prompt) = provider.recovery_prompt.clone() {
            spec.prompt = prompt;
        }
    }
    let attempt = Attempt::run(
        &spec,
        &provider,
        resume.as_deref(),
        fork,
        &mut cancel,
        &mut responses,
        &sink,
        &sessions,
        &gateway_sign_in,
    )
    .await;
    match attempt {
        // The reference fails the turn (ClaudeConversationNotFoundError) and
        // remembers the session, so the next turn recovers its context in a
        // fresh one.
        Outcome::ConversationMissing => {
            if let Some(id) = &resume {
                sessions.mark_missing(id);
            }
            sink.finish(TurnEnd::failed(
                ProviderFailure::new("provider_error", CONVERSATION_NOT_FOUND_FAILURE),
                ThreadDisposition::Reusable,
            ))
        }
        Outcome::Ended(end) => sink.finish(end),
    }
}

/// The reference's ClaudeConversationNotFoundError message.
const CONVERSATION_NOT_FOUND_FAILURE: &str = "Claude Code could not find this conversation to resume. Send the message again to continue in a new Claude session with this thread's history.";

/// What Claude Code saved of a session (the reference's
/// `claudeTranscriptState`).
#[derive(Debug, PartialEq, Eq)]
enum Transcript {
    /// A transcript with a user or assistant message: Claude may resume it.
    Conversation,
    /// Only transcripts holding no conversation (metadata), which can be
    /// neither resumed nor recreated.
    Empty,
    Missing,
    /// An I/O error leaves the resume decision to Claude.
    Unreadable,
}

/// The transcript state of `session` under Claude Code's projects directory:
/// `CLAUDE_CONFIG_DIR` (relative to the turn's folder) or `~/.claude`.
async fn transcript_state(spec: &TurnSpec, provider: &ProviderTurn, session: &str) -> Transcript {
    let Some(projects) = projects_dir(spec, provider) else {
        return Transcript::Unreadable;
    };
    let file = format!("{session}.jsonl");
    tokio::task::spawn_blocking(move || transcript_in(&projects, &file))
        .await
        .unwrap_or(Transcript::Unreadable)
}

/// Claude Code's projects directory: under `CLAUDE_CONFIG_DIR` (relative to the turn's folder)
/// or `~/.claude`.
fn projects_dir(spec: &TurnSpec, provider: &ProviderTurn) -> Option<std::path::PathBuf> {
    let configured = spec
        .env
        .iter()
        .rev()
        .find(|(name, _)| name == "CLAUDE_CONFIG_DIR")
        .map(|(_, value)| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .or_else(|| Some(provider.home_path.trim().to_owned()).filter(|v| !v.is_empty()));
    let base = match configured {
        Some(dir) => std::path::Path::new(&spec.cwd).join(dir),
        None => std::path::Path::new(&std::env::var_os("HOME")?).join(".claude"),
    };
    Some(base.join("projects"))
}

fn transcript_in(projects: &std::path::Path, file: &str) -> Transcript {
    use std::io::BufRead;
    let entries = match std::fs::read_dir(projects) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Transcript::Missing,
        Err(_) => return Transcript::Unreadable,
    };
    let (mut found, mut unreadable) = (false, false);
    for entry in entries {
        let Ok(entry) = entry else {
            unreadable = true;
            continue;
        };
        let path = entry.path().join(file);
        match path.try_exists() {
            Ok(false) => continue,
            Err(_) => {
                unreadable = true;
                continue;
            }
            Ok(true) => {}
        }
        let Ok(handle) = std::fs::File::open(&path) else {
            unreadable = true;
            continue;
        };
        let mut conversation = false;
        for line in std::io::BufReader::new(handle).lines() {
            let Ok(line) = line else {
                unreadable = true;
                break;
            };
            let kind = serde_json::from_str::<Value>(&line)
                .ok()
                .and_then(|entry| entry["type"].as_str().map(str::to_owned));
            if matches!(kind.as_deref(), Some("user" | "assistant")) {
                conversation = true;
                break;
            }
        }
        if conversation {
            return Transcript::Conversation;
        }
        found = true;
    }
    if unreadable {
        Transcript::Unreadable
    } else if found {
        Transcript::Empty
    } else {
        Transcript::Missing
    }
}

enum Outcome {
    Ended(TurnEnd),
    /// The CLI refused `--resume` before it started the turn.
    ConversationMissing,
}

/// The reference's permissionModeForClaudeRuntimePolicy, without Plan mode.
fn permission_mode(runtime_mode: &str) -> &'static str {
    match runtime_mode {
        "approval-required" => "default",
        "auto-accept-edits" => "acceptEdits",
        "auto" => "auto",
        _ => "bypassPermissions",
    }
}

/// The callback ids the reference's SDK gives its hooks, numbered in the
/// order it registers them: the device `SubagentStart` hook when the thread
/// may use devices, then the `Stop` hook every query has.
fn hook_ids(device: bool) -> (Option<&'static str>, &'static str) {
    if device {
        (Some("hook_0"), "hook_1")
    } else {
        (None, "hook_0")
    }
}

/// A `can_use_tool` request waiting for the user.
struct PendingPermission {
    /// The control request to answer.
    request_id: Value,
    tool_name: String,
    input: Value,
    tool_use_id: String,
    suggestions: Option<Value>,
    question: bool,
}

struct Attempt<'a> {
    sink: &'a Sink,
    cli: Cli,
    /// Forked skills' `task_notification`s, held until the fork's own frames are in (Claude
    /// Code sends them after it, ending where the root turn resumes).
    held_forks: Vec<Value>,
    /// Forked skills followed through their transcripts while they run.
    forks: Vec<super::claude_forks::ForkFollow>,
    /// When the running forks' transcripts are next read.
    next_fork_poll: Option<tokio::time::Instant>,
    /// Claude Code's projects directory, where a fork's transcript is.
    projects: Option<std::path::PathBuf>,
    resume: Option<&'a str>,
    /// The thread's running CLI took the turn: it has its MCP servers.
    reused: bool,
    /// The model selection the running CLI ran before this turn's, which
    /// the turn switches it from.
    switched_from: Option<Value>,
    /// The native session the CLI was launched with (`--session-id` or
    /// `--resume`), under which it stays running for the thread's next turn.
    /// As the reference keys its live query: a session Claude Code reports
    /// under another id is resumed by a new CLI.
    session: Option<String>,
    /// Whether the CLI has said anything; refusals come before that.
    answered: bool,
    interrupted: bool,
    /// The message the streamed blocks belong to.
    message_id: Option<String>,
    /// Streamed blocks by index: their item id and kind.
    blocks: HashMap<u64, (String, &'static str)>,
    /// Streamed items the final assistant message has not completed yet.
    open_items: Vec<(String, &'static str)>,
    /// How many text and thinking blocks each assistant message has streamed
    /// and snapshotted, by (message, `text`/`thinking`): a block's item is
    /// `<message>:<kind>:<n>`, as the reference numbers them.
    block_counts: HashMap<(String, &'static str, bool), u64>,
    /// Tool calls still waiting for a result, in the order they started.
    tools: IndexMap<String, ProviderItem>,
    streamed_tools: HashSet<String>,
    tool_blocks: HashMap<u64, StreamedTool>,
    /// The turn's model, which a subagent runs unless its call names another.
    model: Option<String>,
    next_control: u64,
    report_startup: bool,
    open_phase: &'static str,
    startup_phase: Option<&'static str>,
    mcp_registration: Option<String>,
    /// The app thread this turn belongs to, for its MCP sign-in notices.
    app_thread_id: String,
    /// This turn's key in the thread, naming its sign-in notice items.
    turn_key: String,
    /// The native session the CLI reported, for sign-in notice dedupe.
    mcp_native_thread: Option<String>,
    /// Claude's init listed a server whose sign-in state settles after start.
    check_mcp_sign_ins: bool,
    /// The provider session's own state, which closes its sign-in notices and
    /// remembers the ones already shown.
    sessions: std::sync::Arc<super::claude_sessions::Sessions>,
    /// The gateway's sign-in-required state, for failed routed servers.
    gateway_sign_in: std::sync::Arc<GatewaySignIn>,
    /// The `mcp_status` request this turn sent while finishing, and the
    /// result held until its answer arrives.
    mcp_status_request: Option<String>,
    pending_mcp_result: Option<Value>,
    mcp_status_deadline: Option<tokio::time::Instant>,
    /// Lines read while holding the result for `mcp_status`, kept in order
    /// for the CLI's handover to its next turn or idle reader.
    deferred_lines: Vec<String>,
    /// Whether the CLI was given the SubagentStart hook that adds browser/device
    /// text, which also numbers its Stop hook.
    browser_hook: bool,
    device_hook: bool,
    runtime_mode: String,
    responses: &'a mut mpsc::UnboundedReceiver<RuntimeResponse>,
    /// Live control requests (`mcpSignIn`) for this session's CLI, which the
    /// turn answers while it runs: the CLI is the session's whoever reads it.
    control: super::claude_sessions::LiveControl,
    /// Whether any sender can still send a live control command: all are
    /// dropped only after the turn ends.
    control_open: bool,
    /// Permission requests waiting for the user, by request id.
    pending: HashMap<String, PendingPermission>,
    /// The model's context window, the usage's `maxTokens`.
    context_window: Option<u64>,
    /// The latest root model call's usage, as it streams.
    stream_usage: Option<StreamUsage>,
    /// Models of the turn's root assistant messages, in order.
    root_models: Vec<String>,
    /// The `uuid` of the turn's last root assistant message: where a rollback to this turn
    /// resumes the conversation (`resumeSessionAt`).
    last_root_assistant: Option<String>,
    /// Whether the turn started (Claude Code's `init`).
    turn_started: bool,
    /// The turn's `result` message, once it came.
    result: Option<Value>,
    /// Steers written to the CLI and not yet taken: their prompt uuid, and
    /// the steer message's id.
    steers: HashMap<String, String>,
    /// A message steered the turn.
    steered: bool,
    /// What the prompt added to the session's attachment budget, reported
    /// once the turn starts.
    delivered: Option<(u64, u64)>,
    /// The turn's whole usage was reported (with its result, ahead of the
    /// outstanding tool calls it fails).
    usage_reported: bool,
}

/// The MCP server statuses in a `control_response` to `mcp_status`.
fn mcp_status_servers(message: &Value) -> Vec<Value> {
    let response = &message["response"];
    response["response"]["mcpServers"]
        .as_array()
        .or_else(|| response["mcpServers"].as_array())
        .cloned()
        .unwrap_or_default()
}

/// One model call's usage as it streams (`message_start`, then deltas).
struct StreamUsage {
    message_id: String,
    usage: Value,
    /// When the call started (ms), from which its prompt cache lasts.
    requested_at_ms: Option<i64>,
}

impl<'a> Attempt<'a> {
    #[allow(clippy::too_many_arguments)]
    async fn run(
        spec: &TurnSpec,
        provider: &ProviderTurn,
        resume: Option<&'a str>,
        fork: bool,
        cancel: &mut Option<oneshot::Receiver<()>>,
        responses: &'a mut mpsc::UnboundedReceiver<RuntimeResponse>,
        sink: &'a Sink,
        sessions: &std::sync::Arc<super::claude_sessions::Sessions>,
        gateway_sign_in: &std::sync::Arc<GatewaySignIn>,
    ) -> Outcome {
        let binary = program(&provider.binary_path, "claude");
        let mode = if provider.interaction_mode() == "plan" {
            "plan"
        } else {
            permission_mode(provider.runtime_mode())
        };
        // The flags the reference's Claude Agent SDK query passes, in its
        // order.
        let mut args: Vec<String> = [
            "--output-format",
            "stream-json",
            "--verbose",
            "--input-format",
            "stream-json",
            "--thinking=adaptive",
            "--thinking-display=summarized",
        ]
        .map(String::from)
        .into();
        if let Some(effort) = &provider.reasoning_effort {
            args.push(format!("--effort={effort}"));
        }
        if !provider.model.trim().is_empty() {
            args.push(format!("--model={}", provider.model));
        }
        // Requests the CLI does not settle itself come to us in every mode,
        // as the reference installs its permission callback.
        args.push("--permission-prompt-tool=stdio".into());
        if let Some(resume) = resume {
            args.push(format!("--resume={resume}"));
            if fork {
                args.push("--fork-session".into());
            }
        }
        // T3's own tools run without asking, as the reference allows them.
        if provider.mcp.is_some() {
            args.push("--allowedTools=mcp__t3-code__*".into());
        }
        args.push("--tools=default".into());
        args.push(format!("--permission-mode={mode}"));
        if mode == "bypassPermissions" {
            args.push("--allow-dangerously-skip-permissions".into());
        }
        args.push("--include-partial-messages".into());
        args.push(format!("--add-dir={}", spec.cwd));
        for dir in &provider.extra_dirs {
            args.push(format!("--add-dir={dir}"));
        }
        // A rolled-back conversation goes on from the target turn's last message.
        if let (Some(_), Some(at)) = (resume, provider.resume_at.as_deref()) {
            args.push(format!("--resume-session-at={at}"));
        }
        let mut session = resume.map(str::to_owned);
        let mut new_session = None;
        if resume.is_none() || fork {
            // The reference picks a new session's id itself, so the thread
            // names its session even if the CLI never starts.
            let id = uuid::Uuid::new_v4().to_string();
            new_session = Some(format!("--session-id={id}"));
            session = Some(id);
        }
        let mut settings = provider
            .claude_settings
            .as_object()
            .cloned()
            .unwrap_or_default();
        settings.insert("showThinkingSummaries".into(), json!(true));
        args.extend([
            "--thinking-display".into(),
            "summarized".into(),
            "--settings".into(),
            Value::Object(settings).to_string(),
        ]);
        args.extend(provider.launch_args.iter().cloned());
        let mut extra_env = vec![
            ("CLAUDE_CODE_ENTRYPOINT".into(), "t3-code".into()),
            ("CLAUDE_CODE_SDK_READS_SESSION_STATE".into(), "1".into()),
            ("CLAUDE_CODE_MCP_APPS_HOST".into(), "1".into()),
            ("CLAUDE_CODE_STARTUP_FAILURE_RESULTS".into(), "1".into()),
            (
                "CLAUDE_AGENT_SDK_VERSION".into(),
                CLAUDE_AGENT_SDK_VERSION.into(),
            ),
        ];
        if provider.delegated
            && !spec
                .env
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("CLAUDE_CODE_ARTIFACT"))
            && !std::env::vars_os()
                .any(|(name, _)| name.eq_ignore_ascii_case("CLAUDE_CODE_ARTIFACT"))
        {
            extra_env.push(("CLAUDE_CODE_ARTIFACT".into(), "0".into()));
        }
        if !provider.app_thread_id.is_empty() {
            if !spec
                .env
                .iter()
                .any(|(k, v)| k == "CLAUDE_CODE_TASK_LIST_ID" && !v.trim().is_empty())
            {
                extra_env.push((
                    "CLAUDE_CODE_TASK_LIST_ID".into(),
                    provider.app_thread_id.clone(),
                ));
            }
            extra_env.push(("T3CODE_THREAD_ID".into(), provider.app_thread_id.clone()));
        }
        // What the CLI is launched with, but for its session: a turn launched
        // the same way goes to the thread's running CLI.
        // The model selection is not part of it: a running CLI switches
        // model, effort and flag settings in place (`applySelectionLive`).
        let selection = json!({
            "model": provider.model,
            "effort": provider.reasoning_effort,
            "settings": provider.claude_settings,
        });
        let settings_at = args.iter().position(|a| a == "--settings").map(|at| at + 1);
        let launch = json!({
            "binary": binary,
            "args": args
                .iter()
                .enumerate()
                .filter(|(at, a)| {
                    !a.starts_with("--resume=")
                        && !a.starts_with("--model=")
                        && !a.starts_with("--effort=")
                        && Some(*at) != settings_at
                })
                .map(|(_, a)| a)
                .collect::<Vec<_>>(),
            "env": spec.env, "extraEnv": extra_env, "home": provider.home_path,
            "mcp": claude_mcp_launch_key(provider),
            "promptSuggestions": provider.prompt_suggestions,
        })
        .to_string();
        // A held CLI still has the turns a rollback dropped: never reused then.
        let (running, switched_from, control) =
            match resume.filter(|_| !fork && provider.resume_at.is_none()) {
                Some(id) => match sessions.take(id, &launch, &selection).await {
                    Some((cli, from, control)) => (Some(cli), from, Some(control)),
                    None => (None, None, None),
                },
                None => (None, None, None),
            };
        let reused = running.is_some();
        if let (Some(flag), Some(id)) = (&new_session, &session) {
            // A new session's id goes after the flags it shares with a
            // resumed one, as before.
            let at = args
                .iter()
                .position(|a| a == "--thinking-display")
                .unwrap_or(args.len());
            args.insert(at, flag.clone());
            // A fork continues its source's conversation: resumed.
            sink.send(ProviderEvent::ProviderThread {
                driver: CLAUDE_AGENT.into(),
                native_thread_id: id.clone(),
                resumed: fork,
                model: Some(provider.model.clone()).filter(|model| !model.trim().is_empty()),

                opencode2: None,
                native_title: None,
                native_updated_at: None,
                context_usage: None,
                session_started: None,
            });
        }
        // The reference marks only a turn that resumes an interrupted one
        // without a prompt (`resumeTurn`), which this server does not send;
        // a turn in a resumed session is not marked.
        // The options the reference's SDK query logs when it opens
        // (`loggedClaudeQueryOptions`).
        let query_open = (!reused).then(|| {
            let mut options = serde_json::Map::new();
            if !provider.model.trim().is_empty() {
                options.insert("model".into(), provider.model.clone().into());
            }
            options.insert("permissionMode".into(), mode.into());
            if new_session.is_some() {
                options.insert("sessionId".into(), session.clone().into());
            }
            if let Some(resume) = resume {
                options.insert("resume".into(), resume.into());
            }
            options.insert("cwd".into(), spec.cwd.clone().into());
            if provider.mcp.is_some() {
                options.insert("allowedTools".into(), json!(["mcp__t3-code__*"]));
            }
            options.insert(
                "settingKeys".into(),
                json!(provider
                    .claude_settings
                    .as_object()
                    .map(|settings| settings.keys().cloned().collect::<Vec<_>>())
                    .unwrap_or_default()),
            );
            if let Some(effort) = &provider.reasoning_effort {
                options.insert("effort".into(), effort.clone().into());
            }
            options.insert("includePartialMessages".into(), true.into());
            options.insert("pathToClaudeCodeExecutable".into(), binary.clone().into());
            if !provider.launch_args.is_empty() {
                options.insert("hasExtraArgs".into(), true.into());
            }
            if mode == "bypassPermissions" {
                options.insert("allowDangerouslySkipPermissions".into(), true.into());
            }
            options.insert("hasCanUseTool".into(), true.into());
            options.insert("hasEnvironment".into(), true.into());
            if has_mcp(provider) {
                options.insert("hasMcpServers".into(), true.into());
            }
            json!({"type": "query.open", "options": options})
        });
        let cli = match running {
            Some(cli) => Ok(cli),
            None => {
                let mut extra_env = extra_env;
                if let Some(path) = vendor_path(spec, &extra_env) {
                    extra_env.push(path);
                }
                Cli::spawn(
                    spec,
                    Launch {
                        program: binary.clone(),
                        args,
                        home_var: "CLAUDE_CONFIG_DIR",
                        home: &provider.home_path,
                        extra_env,
                        // The thread's own provider session, opened by this turn.
                        log: sink.protocol_log(
                            Protocol::Claude {
                                session: super::provider_session_id(spec, provider, false),
                            },
                            &provider.app_thread_id,
                        ),
                    },
                )
            }
        };
        if let (Ok(cli), Some(open)) = (&cli, query_open) {
            if let Some(log) = cli.log() {
                log.decoded(Direction::Outgoing, open);
            }
        }
        let mut cli = match cli {
            Ok(cli) => cli,
            Err(_) => {
                // The reference's SDK starts Claude Code through a shell, which
                // reports a missing one as exit 127 (upstream #39299).
                tracing::warn!(%binary, "Claude Code could not be started");
                // ClaudeAdapter reports the open phase around MCP registration even
                // when initialization fails. Restore it before ending the turn.
                if provider.report_startup_phase {
                    let open = if resume.is_some() { "resume" } else { "launch" };
                    let report = |phase: &str| {
                        sink.send(ProviderEvent::SessionStartup {
                            phase: Some(phase.into()),
                        });
                    };
                    // The opening session already carries the initial phase.
                    if has_mcp(provider) {
                        report("mcp");
                        report(open);
                    }
                }
                let failure = ProviderFailure::new(
                    "transport_error",
                    "Claude Code process exited with code 127 before it started. Check the server logs for the provider's output, then retry the turn.",
                );
                return Outcome::Ended(TurnEnd::failed(failure, ThreadDisposition::Reusable));
            }
        };
        cli.subagents.begin_turn();
        // A CLI this turn started (or resumed by a new process) gets its own
        // live control channel; a reused CLI's came with it.
        let control = match control {
            Some(control) => control,
            None => sessions.control_channel(session.as_deref()),
        };
        let mut attempt = Attempt {
            sink,
            cli,
            held_forks: Vec::new(),
            forks: Vec::new(),
            next_fork_poll: None,
            projects: projects_dir(spec, provider),
            resume,
            reused,
            switched_from,
            mcp_native_thread: session.clone(),
            session,
            app_thread_id: provider.app_thread_id.clone(),
            turn_key: provider
                .turn_ordinal
                .map_or_else(|| "turn".to_owned(), |ordinal| ordinal.to_string()),
            check_mcp_sign_ins: false,
            sessions: sessions.clone(),
            gateway_sign_in: gateway_sign_in.clone(),
            mcp_status_request: None,
            pending_mcp_result: None,
            mcp_status_deadline: None,
            deferred_lines: Vec::new(),
            answered: false,
            interrupted: false,
            message_id: None,
            blocks: HashMap::new(),
            open_items: vec![],
            block_counts: HashMap::new(),
            tools: IndexMap::new(),
            streamed_tools: HashSet::new(),
            tool_blocks: HashMap::new(),
            model: Some(provider.model.clone()).filter(|model| !model.trim().is_empty()),
            next_control: 1,
            report_startup: provider.report_startup_phase,
            open_phase: if resume.is_some() { "resume" } else { "launch" },
            startup_phase: None,
            mcp_registration: None,
            browser_hook: provider.mcp.as_ref().is_some_and(|mcp| mcp.browser_tools),
            device_hook: provider.mcp.as_ref().is_some_and(|mcp| mcp.device_tools),
            runtime_mode: provider.runtime_mode().to_owned(),
            responses,
            control,
            control_open: true,
            pending: HashMap::new(),
            context_window: provider.context_window,
            stream_usage: None,
            root_models: Vec::new(),
            last_root_assistant: None,
            turn_started: false,
            result: None,
            steers: HashMap::new(),
            steered: false,
            delivered: None,
            usage_reported: false,
        };
        let outcome = attempt.drive(spec, cancel).await;
        attempt.report_phase(None);
        // A prompt the CLI took without starting a turn still counts; one it
        // refused with the session it could not resume does not, as the
        // reference commits no budget for a turn that never opened.
        if !matches!(outcome, Outcome::ConversationMissing) {
            attempt.report_delivery();
        }
        // Steers a completed turn took settle before its usage; ones a
        // stopped turn never took are cancelled after it, as the reference
        // reports them.
        let completed =
            matches!(&outcome, Outcome::Ended(end) if end.status == TurnStatus::Completed);
        if completed {
            attempt.settle_steers(TurnStatus::Completed);
        }
        if let (Outcome::Ended(end), true, false) =
            (&outcome, attempt.turn_started, attempt.usage_reported)
        {
            attempt.sink.send(ProviderEvent::TurnUsage {
                usage: turn_token_usage(
                    attempt.result.as_ref(),
                    end.status,
                    &attempt.root_models,
                    attempt.cli.subagents.ran_any(),
                ),
            });
        }
        // A turn that ended on its own leaves its CLI running for the
        // thread's next turn; Stop closes it, as the reference's interrupt
        // does, and a CLI that stopped (or was stopped) is gone.
        let keep = matches!(&outcome, Outcome::Ended(end) if end.status != TurnStatus::Interrupted);
        if !keep {
            if let Some(id) = &attempt.session {
                sessions.retain_context(id);
            }
        }
        let cli_gone = attempt.session.is_none() || !keep || !attempt.cli.alive();
        if cli_gone && attempt.report_startup {
            attempt.sink.send(ProviderEvent::SessionStartup {
                phase: Some("launch".into()),
            });
        }
        if let Outcome::Ended(end) = &outcome {
            if !completed {
                attempt.settle_steers(end.status);
            }
        }
        let Attempt {
            mut cli,
            session,
            control,
            ..
        } = attempt;
        match session {
            Some(session) if keep && cli.alive() => {
                let route = super::claude_sessions::WakeRoute {
                    suggestion: if completed {
                        super::Suggestion::for_turn(spec)
                    } else {
                        None
                    },
                    app_thread_id: provider.app_thread_id.clone(),
                };
                sessions.keep(session, cli, launch, selection, route, control)
            }
            _ => {
                // The CLI is gone: no sign-in step reaches it any more.
                if let Some(session) = &session {
                    sessions.unregister(session);
                }
                cli.close().await;
            }
        }
        outcome
    }

    async fn drive(
        &mut self,
        spec: &TurnSpec,
        cancel: &mut Option<oneshot::Receiver<()>>,
    ) -> Outcome {
        // A continuation run shows the wake the thread's running CLI
        // buffered while idle, as the reference drains its wake buffer, and
        // sends nothing; with no wake left (the CLI closed, or a turn took
        // it), it completes without a turn.
        let continuation = spec.provider.as_ref().is_some_and(|p| p.continuation);
        if continuation && (!self.reused || self.cli.buffered_lines().next().is_none()) {
            return Outcome::Ended(TurnEnd::completed());
        }
        // T3's instructions for the agent, appended to Claude Code's system
        // prompt as the reference's query initializes it, once per CLI.
        if !self.reused {
            let mcp = spec.provider.as_ref().and_then(|p| p.mcp.as_ref());
            let browser = mcp.is_some_and(|mcp| mcp.browser_tools);
            let device = mcp.is_some_and(|mcp| mcp.device_tools);
            let request_id = format!("t3-initialize-{}", self.next_control);
            self.next_control += 1;
            let mut init = json!({"subtype": "initialize", "hooks": {}});
            if spec.provider.as_ref().is_some_and(|p| p.prompt_suggestions) {
                init["promptSuggestions"] = json!(true);
            }
            let (subagent, stop) = hook_ids(browser || device);
            // Native subagents start from their task, not this session's
            // system prompt, so a SubagentStart hook gives them browser/device text.
            if let Some(subagent) = subagent {
                init["hooks"]["SubagentStart"] = json!([{"hookCallbackIds": [subagent]}]);
            }
            // The reference's goal Stop hook, which every query registers.
            init["hooks"]["Stop"] = json!([{"hookCallbackIds": [stop]}]);
            init["appendSystemPrompt"] = json!(crate::agent_instructions::claude_append(
                mcp.is_some(),
                browser,
                device,
                spec.provider
                    .as_ref()
                    .map_or("", |p| p.agent_feedback.as_str()),
            ));
            let request = json!({"type": "control_request", "request_id": request_id,
                "request": init});
            if self.cli.write(&request).await.is_err() {
                return self.closed().await;
            }
        }
        // T3's MCP server, acting as the thread, and the user's servers, as
        // the reference's query sets them (`setMcpServers`) before the prompt,
        // once per CLI. A changed route changes the launch key, so a reused
        // CLI already holds its current servers.
        if let Some(servers) = spec
            .provider
            .as_ref()
            .filter(|_| !self.reused)
            .and_then(claude_mcp_servers)
        {
            let request_id = format!("t3-mcp-{}", self.next_control);
            self.mcp_registration = Some(request_id.clone());
            self.next_control += 1;
            let request = json!({"type": "control_request", "request_id": request_id,
            "request": {"subtype": "mcp_set_servers", "servers": servers}});
            if self.cli.write(&request).await.is_err() {
                return self.closed().await;
            }
        }
        // A running CLI given another model selection switches to it before
        // the prompt (`applySelectionLive`): the model when it changed, then
        // the flag settings.
        if let (Some(live), Some(provider)) = (self.switched_from.take(), spec.provider.as_ref()) {
            let mut requests = Vec::new();
            if live["model"].as_str() != Some(provider.model.as_str()) {
                requests.push(json!({"subtype": "set_model", "model": provider.model}));
            }
            let mut flags = serde_json::Map::new();
            if let Some(effort) = &provider.reasoning_effort {
                flags.insert("effortLevel".into(), json!(effort));
            }
            for key in ["fastMode", "ultracode"] {
                flags.insert(key.into(), provider.claude_settings[key].clone());
            }
            requests.push(json!({"subtype": "apply_flag_settings", "settings": flags}));
            for request in requests {
                let request_id = format!("t3-selection-{}", self.next_control);
                self.next_control += 1;
                let request = json!({"type": "control_request", "request_id": request_id,
                    "request": request});
                if self.cli.write(&request).await.is_err() {
                    return self.closed().await;
                }
            }
        }
        // A plain prompt goes as a string, as the reference's
        // makeClaudeUserMessage builds it. With attachments
        // (`makeClaudeUserMessageWithAttachments`), each image goes as a
        // base64 block, then the text naming every attachment's file.
        let attachments = spec
            .provider
            .as_ref()
            .map(|p| p.attachments.as_slice())
            .unwrap_or_default();
        let mut image_bytes = 0u64;
        let content = if attachments.is_empty() {
            json!(spec.prompt)
        } else {
            use crate::workspace::attachment_prompt as prompt;
            let text = prompt::text_with_paths(&spec.prompt, attachments);
            let mut blocks = Vec::new();
            for attachment in attachments.iter().filter(|a| a["type"] == "image") {
                let mime = attachment["mimeType"].as_str().unwrap_or_default();
                let failure = |detail: String| {
                    Outcome::Ended(TurnEnd::failed(
                        ProviderFailure::new("provider_error", detail),
                        ThreadDisposition::Reusable,
                    ))
                };
                if !matches!(
                    mime,
                    "image/gif" | "image/jpeg" | "image/png" | "image/webp"
                ) {
                    return failure(format!("Unsupported Claude image attachment type '{mime}'"));
                }
                let data = match prompt::image_base64(attachment) {
                    Ok(data) => data,
                    Err(detail) => return failure(detail.trim_end_matches('.').to_owned()),
                };
                image_bytes += data.len() as u64 + 128;
                blocks.push(json!({"type": "image", "source": {"type": "base64", "media_type": mime, "data": data}}));
            }
            if !text.is_empty() {
                blocks.push(json!({"type": "text", "text": text}));
            }
            json!(blocks)
        };
        let prompt = json!({
            "type": "user",
            "session_id": "",
            "message": {"role": "user", "content": content},
            "parent_tool_use_id": null,
        });
        if !continuation && self.cli.write(&prompt).await.is_err() {
            return self.closed().await;
        }
        // What the prompt adds to the session's attachment budget, which
        // the reference reports once the turn starts.
        // With attachments it counts the text block and each image's base64.
        let delivered = if attachments.is_empty() {
            content.to_string().len() as u64
        } else {
            let text = content
                .as_array()
                .into_iter()
                .flatten()
                .filter(|block| block["type"] == "text")
                .cloned()
                .collect::<Vec<_>>();
            json!(text).to_string().len() as u64 + image_bytes
        };
        self.delivered = (!continuation).then_some((delivered, 0));
        let mut deadline = None;
        loop {
            let line = tokio::select! {
                line = self.cli.next_line() => line,
                command = self.control.next(), if self.control_open => {
                    // A live control request (`mcpSignIn`) is the session's
                    // while the turn runs too: written to the CLI here,
                    // answered in `handle`.
                    match command {
                        Some(super::claude_sessions::Control::Request { request, reply }) => {
                            self.control.request(&mut self.cli, request, reply).await;
                        }
                        Some(
                            super::claude_sessions::Control::Stop
                            | super::claude_sessions::Control::Retire(_),
                        ) => {}
                        None => self.control_open = false,
                    }
                    continue;
                }
                _ = cancelled(cancel), if !self.interrupted => {
                    // A thread change detached the session: the reference
                    // stops the session's process, and the turn's stream
                    // closes.
                    if super::take_detached(&spec.turn_id) {
                        self.cli.kill_now();
                        return Outcome::Ended(TurnEnd::failed(
                            super::detached_failure(),
                            ThreadDisposition::Reusable,
                        ));
                    }
                    self.interrupted = true;
                    self.interrupt().await;
                    // The reference closes the query after its interrupt,
                    // which aborts a waiting request's callback: it ends
                    // cancelled.
                    let mut waiting: Vec<String> = self.pending.drain().map(|(id, _)| id).collect();
                    waiting.sort();
                    for id in waiting {
                        self.sink.send(ProviderEvent::RuntimeRequestClosed {
                            id,
                            status: "cancelled".into(),
                        });
                    }
                    deadline = Some(tokio::time::Instant::now() + INTERRUPT_GRACE);
                    continue;
                }
                _ = sleep_until(deadline) => return Outcome::Ended(TurnEnd::interrupted(true)),
                _ = sleep_until(self.mcp_status_deadline), if self.mcp_status_deadline.is_some() => {
                    if let Some(outcome) = self.finish_mcp_status(Vec::new()) {
                        return outcome;
                    }
                    continue;
                }
                _ = sleep_until(self.next_fork_poll), if self.next_fork_poll.is_some() => {
                    self.poll_forks().await;
                    continue;
                }
                response = next_response(self.responses) => {
                    self.respond(response).await;
                    continue;
                }
            };
            let Some(line) = line else {
                if self.interrupted {
                    return Outcome::Ended(TurnEnd::interrupted(true));
                }
                return self.closed().await;
            };
            if self.mcp_status_request.is_some() {
                if let Some(outcome) = self.handle_while_finishing(line).await {
                    return outcome;
                }
                continue;
            }
            if let Some(outcome) = self.handle_available(line).await {
                return outcome;
            }
        }
    }

    /// The SDK reads control requests directly from the transport while the adapter
    /// consumes queued assistant output. Service a ready callback before publishing
    /// that backlog, without waiting for another frame or passing a turn boundary.
    async fn handle_available(&mut self, mut line: String) -> Option<Outcome> {
        let mut queued = Vec::new();
        let barrier = loop {
            let Ok(message) = serde_json::from_str::<Value>(&line) else {
                break None;
            };
            match message["type"].as_str() {
                Some("stream_event" | "assistant") => queued.push(message),
                Some("control_request" | "control_cancel_request") => {
                    // Streamed tools become visible as soon as the block
                    // opens. Preserve the causal order before a permission
                    // callback, without processing the entire queued turn.
                    let visible = queued.iter().rposition(|frame: &Value| {
                        frame["type"] == "stream_event"
                            && (frame["event"]["type"] == "message_start"
                                || (frame["event"]["type"] == "content_block_start"
                                    && matches!(
                                        frame["event"]["content_block"]["type"].as_str(),
                                        Some("tool_use" | "server_tool_use" | "mcp_tool_use")
                                    )))
                    });
                    if let Some(last) = visible {
                        for frame in queued.drain(..=last) {
                            if let Some(end) = self.handle(frame).await {
                                return Some(end);
                            }
                        }
                    }
                    self.handle(message).await;
                    break None;
                }
                _ => break Some(message),
            }
            // Return to the select loop regularly so a busy stream cannot starve
            // an interrupt or the user's reply.
            if queued.len() >= 32 {
                break None;
            }
            match self.cli.next_line().now_or_never().flatten() {
                Some(next) => line = next,
                None => break None,
            }
        };
        for frame in queued.into_iter().chain(barrier) {
            if let Some(end) = self.handle(frame).await {
                return Some(end);
            }
        }
        None
    }

    /// The CLI closed its output before the turn ended.
    async fn closed(&mut self) -> Outcome {
        let status = self.cli.exit_status().await;
        if !self.answered
            && self.resume.is_some()
            && self.cli.stderr_contains(CONVERSATION_NOT_FOUND)
        {
            return Outcome::ConversationMissing;
        }
        let failure = if self.answered {
            claude_crashed(status)
        } else {
            // The CLI's stderr is logged only at debug level; a startup exit is
            // the one time a user needs it in the server log.
            let stderr = self.cli.stderr_tail();
            tracing::warn!(target: "provider_turns", ?status, stderr = %stderr.trim_end(),
                "Claude Code exited before it started");
            super::claude_startup_exit(status, super::ClaudeStartupCause::from_stderr(&stderr))
        };
        Outcome::Ended(TurnEnd::failed(failure, ThreadDisposition::Reusable))
    }

    async fn interrupt(&mut self) {
        let request_id = format!("t3-interrupt-{}", self.next_control);
        self.next_control += 1;
        let _ = self
            .cli
            .write(&json!({"type": "control_request", "request_id": request_id,
                "request": {"subtype": "interrupt"}}))
            .await;
    }

    /// Report what the prompt added to the attachment budget, once.
    fn report_delivery(&mut self) {
        if let Some((bytes, pages)) = self.delivered.take() {
            self.sink
                .send(ProviderEvent::PromptDelivered { bytes, pages });
        }
    }

    fn report_phase(&mut self, phase: Option<&'static str>) {
        if self.report_startup && self.startup_phase != phase {
            self.startup_phase = phase;
            self.sink.send(ProviderEvent::SessionStartup {
                phase: phase.map(str::to_owned),
            });
        }
    }

    /// Read the running forks' transcripts, then poll again in a second.
    async fn poll_forks(&mut self) {
        let mut forks = std::mem::take(&mut self.forks);
        for fork in forks.iter_mut().filter(|fork| !fork.finished) {
            self.drain_fork(fork).await;
        }
        self.forks = forks;
        self.next_fork_poll = self
            .forks
            .iter()
            .any(|fork| !fork.finished)
            .then(|| tokio::time::Instant::now() + super::claude_forks::POLL);
    }

    /// A fork ended: read the rest of its transcript, waiting once for its report to be
    /// written when it was not yet (`WORKFLOW_MEMBER_TRANSCRIPT_FLUSH_MS`).
    async fn finish_fork(&mut self, task: &str) {
        let Some(index) = self.forks.iter().position(|fork| fork.task == task) else {
            return;
        };
        let mut fork = self.forks.remove(index);
        self.drain_fork(&mut fork).await;
        if fork.located() && !fork.turn_ended {
            tokio::time::sleep(super::claude_forks::FLUSH).await;
            self.drain_fork(&mut fork).await;
        }
        fork.finished = true;
        self.forks.insert(index, fork);
        if !self.forks.iter().any(|fork| !fork.finished) {
            self.next_fork_poll = None;
        }
    }

    /// Show what `fork`'s transcript holds that was not shown yet.
    async fn drain_fork(&mut self, fork: &mut super::claude_forks::ForkFollow) {
        let (Some(projects), Some(session)) = (self.projects.clone(), self.session.clone()) else {
            return;
        };
        for line in fork.read(&projects, &session).await {
            for item in child_items(&mut self.cli.subagents, &line, false).unwrap_or_default() {
                self.sink.send(ProviderEvent::TurnItem { item });
            }
        }
    }

    async fn handle(&mut self, message: Value) -> Option<Outcome> {
        let before = self.cli.background.published();
        self.cli.background.observe_turn(&message);
        // The provider thread lists the tasks running now
        // (`emitRosterUpdate`).
        if let Some(tasks) = self.cli.background.changed(&before) {
            self.sink.send(ProviderEvent::BackgroundTasks { tasks });
        } else if message["type"] == "result" && message["parent_tool_use_id"].is_null() {
            if let Some(tasks) = self.cli.background.unsent() {
                self.sink
                    .report_at_end(ProviderEvent::BackgroundTasks { tasks });
            }
        }
        let kind = message["type"].as_str().unwrap_or_default();
        // When `system/init` adopts a different session id than the one the CLI was launched with,
        // `ClaudeAdapterV2` runs `adoptNativeSessionId` before clearing `startupPhase`, so
        // `provider-turn.updated` lands before `provider-session.updated`.
        let adopted_init = kind == "system"
            && message["subtype"] == "init"
            && message["session_id"]
                .as_str()
                .is_some_and(|id| !id.is_empty() && self.session.as_deref() != Some(id));
        if kind == "system" && message["subtype"] == "init" {
            self.observe_mcp_init(&message);
        }
        if kind == "control_response" {
            // A live control request's own answer (`mcpSignIn`) goes to its
            // waiter, the turn's own ones below to the startup phase.
            self.control.answer(&message);
            let request = message["response"]["request_id"].as_str();
            if request.is_some_and(|id| id.starts_with("t3-initialize-"))
                && self.mcp_registration.is_some()
            {
                self.report_phase(Some("mcp"));
            } else if self.mcp_registration.is_some() && request == self.mcp_registration.as_deref()
            {
                self.mcp_registration = None;
                self.report_phase(Some(self.open_phase));
            }
        } else if self.startup_phase.is_some()
            && !adopted_init
            && message["parent_tool_use_id"].is_null()
        {
            let subtype = message["subtype"].as_str().unwrap_or("");
            if kind != "system"
                || !subtype.starts_with("task_")
                || (subtype == "task_started" && message["spawn_depth"].as_u64().unwrap_or(1) <= 1)
            {
                self.report_phase(None);
            }
        }
        if kind != "control_response" {
            self.answered = true;
        }
        self.accept_steers(&message);
        // Subagents' own messages stay inside their tool call; a native subagent's go to its
        // child thread.
        let nested = !message["parent_tool_use_id"].is_null();
        // A fork's frame its transcript already showed is not shown again.
        let shown = message["parent_tool_use_id"].as_str().is_some_and(|call| {
            message["uuid"].as_str().is_some_and(|uuid| {
                self.forks
                    .iter()
                    .any(|fork| fork.call == call && fork.shown(uuid))
            })
        });
        let items = if shown {
            None
        } else {
            child_items(&mut self.cli.subagents, &message, true)
        };
        for item in items.unwrap_or_default() {
            self.sink.send(ProviderEvent::TurnItem { item });
        }
        // A fork's frames end where the root turn resumes (a system frame can come between).
        let fork_frames_done =
            kind == "result" || (matches!(kind, "user" | "assistant" | "stream_event") && !nested);
        if fork_frames_done && !self.held_forks.is_empty() {
            // The fork's transcript is done with once its frames are in.
            let ended: Vec<String> = self
                .held_forks
                .iter()
                .filter_map(|held| held["task_id"].as_str().map(str::to_owned))
                .collect();
            self.forks.retain(|fork| !ended.contains(&fork.task));
        }
        if fork_frames_done {
            for held in std::mem::take(&mut self.held_forks) {
                for item in self.cli.subagents.frame(&held, self.model.as_deref()) {
                    self.sink.send(ProviderEvent::TurnItem { item });
                }
            }
        }
        let forked_end = kind == "system"
            && message["subtype"] == "task_notification"
            && message["task_id"]
                .as_str()
                .is_some_and(|task| self.cli.subagents.forked(task));
        if forked_end {
            // Read the rest of the transcript, the report too, before the fork can settle.
            let task = message["task_id"].as_str().unwrap_or_default().to_owned();
            self.finish_fork(&task).await;
            self.held_forks.push(message.clone());
        } else if kind == "system"
            && matches!(
                message["subtype"].as_str(),
                Some("task_started" | "task_progress" | "task_notification")
            )
        {
            for item in self.cli.subagents.frame(&message, self.model.as_deref()) {
                self.sink.send(ProviderEvent::TurnItem { item });
            }
            // A forked skill's transcript is followed while it runs: the stream withholds its
            // frames until it ends.
            if message["subtype"] == "task_started" {
                if let Some(call) = super::claude_subagents::forked_skill_call(&message) {
                    let task = message["task_id"].as_str().unwrap_or_default().to_owned();
                    if self.cli.subagents.forked(&task) {
                        self.forks.retain(|fork| fork.call != call);
                        self.forks
                            .push(super::claude_forks::ForkFollow::new(task, call));
                        self.next_fork_poll.get_or_insert_with(|| {
                            tokio::time::Instant::now() + super::claude_forks::POLL
                        });
                    }
                }
            }
        }
        match kind {
            "system" if message["subtype"] == "init" => {
                let session = message["session_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let thread = ProviderEvent::ProviderThread {
                    driver: CLAUDE_AGENT.into(),
                    // The CLI was told to resume a session, so the one it
                    // reports continues it.
                    resumed: self.resume.is_some(),
                    native_thread_id: session,
                    model: message["model"].as_str().map(str::to_owned),

                    opencode2: None,
                    native_title: None,
                    native_updated_at: None,
                    context_usage: None,
                    session_started: None,
                };
                // A new session keeps the id it was given until the turn
                // ends, as the reference's thread does; then it names the
                // session the CLI reported.
                if self.resume.is_some() {
                    self.sink.send(thread);
                } else {
                    self.sink.report_thread_at_end(thread);
                }
                self.turn_started = true;
                self.sink.send(ProviderEvent::ProviderTurn {
                    native_turn_id: None,
                    native_turn_ref: None,
                    conversation_head: None,
                    status: TurnStatus::Running,
                    model: None,
                    session: None,
                    history_injected: false,
                });
                if adopted_init {
                    self.report_phase(None);
                }
                self.report_delivery();
            }
            "stream_event" if !nested => self.stream_event(&message["event"]),
            "assistant" if !nested => {
                if let Some(uuid) = message["uuid"].as_str() {
                    self.last_root_assistant = Some(uuid.to_owned());
                }
                self.assistant(&message["message"])
            }
            "user" if !nested => self.tool_results(&message),
            "control_request" => self.answer(&message).await,
            "control_cancel_request" => self.withdraw(&message["request_id"]),
            // A steer ends the segment it cut off, not the turn.
            "result"
                if self.steered
                    && matches!(
                        message["terminal_reason"].as_str(),
                        Some("aborted_streaming" | "aborted_tools")
                    ) => {}
            "result" => {
                if self.check_mcp_sign_ins && self.mcp_status_request.is_none() {
                    const MCP_STATUS_TIMEOUT: std::time::Duration =
                        std::time::Duration::from_secs(2);
                    let request_id = format!("t3-mcp-status-{}", self.next_control);
                    self.next_control += 1;
                    let request = json!({
                        "type": "control_request",
                        "request_id": request_id,
                        "request": {"subtype": "mcp_status"}
                    });
                    if self.cli.write(&request).await.is_ok() {
                        self.mcp_status_request = Some(request_id);
                        self.pending_mcp_result = Some(message.clone());
                        self.mcp_status_deadline =
                            Some(tokio::time::Instant::now() + MCP_STATUS_TIMEOUT);
                        return None;
                    }
                }
                return Some(self.result(&message));
            }
            _ => {}
        }
        None
    }

    /// One line while the turn holds its result for `mcp_status`: the reply
    /// finishes the turn, a live control request or response is served as
    /// usual, and any other line is kept for the CLI's normal handover (the
    /// next turn or an idle wake), not consumed by this one.
    async fn handle_while_finishing(&mut self, line: String) -> Option<Outcome> {
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            self.deferred_lines.push(line);
            return None;
        };
        match message["type"].as_str() {
            Some("control_response") => {
                if message["response"]["request_id"].as_str() == self.mcp_status_request.as_deref()
                {
                    let statuses = mcp_status_servers(&message);
                    return self.finish_mcp_status(statuses);
                }
                self.control.answer(&message);
                None
            }
            Some("control_request") => {
                self.answer(&message).await;
                None
            }
            Some("control_cancel_request") => {
                self.withdraw(&message["request_id"]);
                None
            }
            _ => {
                self.deferred_lines.push(line);
                None
            }
        }
    }

    /// Finishes the held turn once its `mcp_status` answers (or times out),
    /// showing a sign-in notice for each server that needs one.
    fn finish_mcp_status(&mut self, statuses: Vec<Value>) -> Option<Outcome> {
        self.mcp_status_request = None;
        self.mcp_status_deadline = None;
        for line in std::mem::take(&mut self.deferred_lines) {
            self.cli.buffer_line(line);
        }
        self.check_mcp_sign_ins = statuses.iter().any(|status| status["status"] == "pending");
        let native = self.mcp_native_thread.clone().unwrap_or_default();
        for status in &statuses {
            let Some(name) = status["name"].as_str() else {
                continue;
            };
            if status["status"] == "connected" {
                self.sessions
                    .clear_mcp_sign_in_notice(&self.app_thread_id, &native, name);
                continue;
            }
            if !claude_mcp_status_needs_sign_in(&self.gateway_sign_in, &self.app_thread_id, status)
            {
                continue;
            }
            if !self
                .sessions
                .claim_mcp_sign_in_notice(&self.app_thread_id, &native, name)
            {
                continue;
            }
            let native_item_id = format!("mcp-sign-in:{}:{name}", self.turn_key);
            self.sink.send(ProviderEvent::TurnItem {
                item: claude_mcp_sign_in_notice(&native_item_id, name),
            });
        }
        let result = self.pending_mcp_result.take()?;
        Some(self.result(&result))
    }

    /// The servers Claude's `system/init` lists: connected ones clear their
    /// old sign-in notice, and any still connecting or needing a sign-in
    /// makes the turn check `mcp_status` when it ends.
    fn observe_mcp_init(&mut self, message: &Value) {
        let Some(servers) = message["mcp_servers"].as_array() else {
            return;
        };
        self.mcp_native_thread = message["session_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .or_else(|| self.session.clone());
        let native = self.mcp_native_thread.clone().unwrap_or_default();
        for server in servers {
            let Some(name) = server["name"].as_str() else {
                continue;
            };
            if server["status"] == "connected" {
                self.sessions
                    .clear_mcp_sign_in_notice(&self.app_thread_id, &native, name);
            }
        }
        self.check_mcp_sign_ins = servers.iter().any(|server| {
            let Some(name) = server["name"].as_str() else {
                return false;
            };
            !name.starts_with("claude.ai ")
                && matches!(
                    server["status"].as_str(),
                    Some("pending" | "needs-auth" | "failed")
                )
        });
    }

    fn stream_event(&mut self, event: &Value) {
        match event["type"].as_str() {
            Some("message_start") => {
                self.message_id = event["message"]["id"].as_str().map(str::to_owned);
                self.blocks.clear();
                self.tool_blocks.clear();
                let usage = &event["message"]["usage"];
                if usage.is_object() {
                    self.stream_usage = Some(StreamUsage {
                        message_id: self.message_id.clone().unwrap_or_default(),
                        usage: usage.clone(),
                        requested_at_ms: Some(now_ms()),
                    });
                    self.emit_usage();
                }
            }
            Some("message_delta") => {
                let delta = &event["usage"];
                if let (Some(stream), true) = (self.stream_usage.as_mut(), delta.is_object()) {
                    // The reference's mergeClaudeStreamUsage.
                    for key in [
                        "input_tokens",
                        "cache_creation_input_tokens",
                        "cache_read_input_tokens",
                    ] {
                        if !delta[key].is_null() {
                            stream.usage[key] = delta[key].clone();
                        }
                    }
                    stream.usage["output_tokens"] = delta["output_tokens"].clone();
                    self.emit_usage();
                }
            }
            Some("content_block_start") => {
                let index = event["index"].as_u64().unwrap_or_default();
                let block = &event["content_block"];
                let kind = match block["type"].as_str() {
                    Some("tool_use" | "server_tool_use" | "mcp_tool_use") => {
                        let (Some(id), Some(name)) = (block["id"].as_str(), block["name"].as_str())
                        else {
                            return;
                        };
                        if matches!(name, "Agent" | "TodoWrite") || self.tools.contains_key(id) {
                            return;
                        }
                        self.tool_blocks.insert(
                            index,
                            StreamedTool {
                                id: id.to_owned(),
                                name: name.to_owned(),
                                partial: String::new(),
                            },
                        );
                        self.streamed_tools.insert(id.to_owned());
                        self.publish_tool(tool_item(id, name, &block["input"]));
                        return;
                    }
                    Some("text") => "assistant_message",
                    Some("thinking") => "reasoning",
                    _ => return,
                };
                let message = self.message_id.as_deref().unwrap_or("message").to_owned();
                let label = if kind == "assistant_message" {
                    "text"
                } else {
                    "thinking"
                };
                let id = format!(
                    "{message}:{label}:{}",
                    self.next_block(&message, label, true)
                );
                self.blocks.insert(index, (id.clone(), kind));
                self.open_items.push((id.clone(), kind));
                self.sink.send(ProviderEvent::TurnItem {
                    item: ProviderItem::new(id, kind, "running")
                        .with("text", "")
                        .with("streaming", true),
                });
            }
            Some("content_block_delta") => {
                let index = event["index"].as_u64().unwrap_or_default();
                if event["delta"]["type"] == "input_json_delta" {
                    let Some(chunk) = event["delta"]["partial_json"].as_str() else {
                        return;
                    };
                    if let Some(block) = self.tool_blocks.get_mut(&index) {
                        let item = block.append(chunk);
                        if item.is_some()
                            || block.partial.encode_utf16().count() >= STREAMED_TOOL_LIMIT
                        {
                            self.tool_blocks.remove(&index);
                        }
                        if let Some(item) = item {
                            if self.streamed_tools.contains(&item.id) {
                                self.publish_tool(item);
                            }
                        }
                    }
                    return;
                }
                let Some((id, _)) = self.blocks.get(&index) else {
                    return;
                };
                let delta = &event["delta"];
                let text = delta["text"].as_str().or(delta["thinking"].as_str());
                if let Some(text) = text {
                    self.sink.send(ProviderEvent::TurnItemDelta {
                        held: false,
                        item_id: id.clone(),
                        delta: text.into(),
                    });
                }
            }
            _ => {}
        }
    }

    /// A complete assistant message: finish its streamed items and start its
    /// tool calls.
    /// The latest call's usage as the turn's `tokenUsage`, as the
    /// reference's emitContextUsage reports it; usage without input is a
    /// placeholder and is skipped.
    fn emit_usage(&mut self) {
        let Some(stream) = &self.stream_usage else {
            return;
        };
        let usage = &stream.usage;
        let count = |key: &str| usage[key].as_u64().unwrap_or(0);
        let input = count("input_tokens")
            + count("cache_creation_input_tokens")
            + count("cache_read_input_tokens");
        if input == 0 {
            return;
        }
        let output = count("output_tokens");
        let creation = &usage["cache_creation"];
        let ttl = if creation["ephemeral_1h_input_tokens"].as_u64().unwrap_or(0) > 0 {
            Some(60 * 60_000)
        } else if creation["ephemeral_5m_input_tokens"].as_u64().unwrap_or(0) > 0 {
            Some(5 * 60_000)
        } else {
            None
        };
        let expires = ttl
            .zip(stream.requested_at_ms)
            .map(|(ttl, started)| crate::auth_service::iso(started + ttl as i64));
        self.sink.send(ProviderEvent::Usage {
            usage: TokenUsage {
                used_tokens: input + output,
                max_tokens: self.context_window,
                input_tokens: input,
                cached_input_tokens: count("cache_read_input_tokens"),
                output_tokens: output,
                reasoning_output_tokens: 0,
                prompt_cache_ttl_ms: ttl,
                prompt_cache_expires_at: expires,
            },
        });
    }

    fn assistant(&mut self, message: &Value) {
        // The model each root call ran on (not Claude Code's own notices).
        if let Some(model) = message["model"].as_str().filter(|m| *m != "<synthetic>") {
            if !self.root_models.iter().any(|known| known == model) {
                self.root_models.push(model.to_owned());
            }
            self.sink.send(ProviderEvent::ProviderTurn {
                native_turn_id: None,
                native_turn_ref: None,
                conversation_head: None,
                status: TurnStatus::Running,
                model: Some(model.to_owned()),
                session: None,
                history_injected: false,
            });
            // An assistant snapshot of a call that did not stream fills in
            // its usage, as the reference fills gaps in streamed usage.
            let snapshot = &message["usage"];
            let id = message["id"].as_str().unwrap_or_default();
            if snapshot.is_object()
                && self
                    .stream_usage
                    .as_ref()
                    .is_none_or(|stream| stream.message_id != id)
            {
                self.stream_usage = Some(StreamUsage {
                    message_id: id.to_owned(),
                    usage: snapshot.clone(),
                    requested_at_ms: None,
                });
                self.emit_usage();
            }
        }
        let message_id = message["id"].as_str().unwrap_or("message").to_owned();
        for block in message["content"].as_array().into_iter().flatten() {
            match block["type"].as_str() {
                Some(label @ ("text" | "thinking")) => {
                    let (label, kind) = if label == "text" {
                        ("text", "assistant_message")
                    } else {
                        ("thinking", "reasoning")
                    };
                    let index = self.next_block(&message_id, label, false);
                    let text = block["text"]
                        .as_str()
                        .or(block["thinking"].as_str())
                        .unwrap_or_default();
                    // The oldest open item of this kind is the one just streamed.
                    let id =
                        match self.open_items.iter().position(|(id, k)| {
                            *k == kind && id.starts_with(&format!("{message_id}:"))
                        }) {
                            Some(position) => self.open_items.remove(position).0,
                            None => format!("{message_id}:{label}:{index}"),
                        };
                    self.sink.send(ProviderEvent::TurnItem {
                        item: ProviderItem::new(id, kind, "completed")
                            .with("text", text)
                            .with("streaming", false),
                    });
                }
                Some("tool_use" | "server_tool_use" | "mcp_tool_use") => self.tool_use(block),
                _ => {}
            }
        }
    }

    /// The next number of `message`'s `label` blocks, streamed or
    /// snapshotted.
    fn next_block(&mut self, message: &str, label: &'static str, streamed: bool) -> u64 {
        let count = self
            .block_counts
            .entry((message.to_owned(), label, streamed))
            .or_default();
        *count += 1;
        *count - 1
    }

    fn tool_use(&mut self, block: &Value) {
        let Some(id) = block["id"].as_str() else {
            return;
        };
        // A complete frame replaces a streaming preview. Permissions and
        // repeated non-streamed frames must not start the same call twice.
        if !self.streamed_tools.remove(id) && self.tools.contains_key(id) {
            return;
        }
        let name = block["name"].as_str().unwrap_or_default();
        let input = &block["input"];
        // A native subagent shows as its subagent, not as a tool call.
        if name == "Agent" {
            self.cli.subagents.call(id, input);
            return;
        }
        if name == "TodoWrite" {
            let steps = input["todos"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|todo| {
                    Some(PlanStep {
                        step: todo["content"].as_str()?.into(),
                        status: match todo["status"].as_str() {
                            Some("in_progress") => "inProgress",
                            Some("completed") => "completed",
                            _ => "pending",
                        }
                        .into(),
                    })
                })
                .collect();
            self.sink.send(ProviderEvent::Plan {
                steps,
                explanation: None,
            });
            return;
        }
        self.publish_tool(tool_item(id, name, input));
    }

    fn publish_tool(&mut self, item: ProviderItem) {
        // Keep the complete edit for the final result, while streaming only
        // changes of file name to the client.
        let unchanged = item.kind == "file_change"
            && self
                .tools
                .get(&item.id)
                .is_some_and(|old| old.fields.get("fileName") == item.fields.get("fileName"));
        if !unchanged {
            self.sink
                .send(ProviderEvent::TurnItem { item: item.clone() });
        }
        self.tools.insert(item.id.clone(), item);
    }

    fn tool_results(&mut self, message: &Value) {
        let results = message["message"]["content"]
            .as_array()
            .map_or(0, |blocks| {
                blocks.iter().filter(|b| b["type"] == "tool_result").count()
            });
        for block in message["message"]["content"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if block["type"] != "tool_result" {
                continue;
            }
            // An Agent call's result settles its subagent, which is not a tool call.
            let structured = if results == 1 {
                &message["tool_use_result"]
            } else {
                &Value::Null
            };
            if let Some(call) = block["tool_use_id"].as_str() {
                if self.cli.subagents.task_of(call).is_some() {
                    if let Some(item) = self.cli.subagents.call_result(call, block, structured) {
                        self.sink.send(ProviderEvent::TurnItem { item });
                    }
                    continue;
                }
            }
            let Some(item) = block["tool_use_id"]
                .as_str()
                .and_then(|id| self.tools.shift_remove(id))
            else {
                continue;
            };
            self.streamed_tools.remove(&item.id);
            let item = settle_tool(item, block, message);
            self.sink.send(ProviderEvent::TurnItem { item });
        }
    }

    /// Answer a control request from Claude Code. A `can_use_tool` request
    /// is settled now where the reference settles it itself, and otherwise
    /// waits for the user.
    async fn answer(&mut self, message: &Value) {
        let request = &message["request"];
        let request_id = message["request_id"].clone();
        let has_subagent_hook = self.browser_hook || self.device_hook;
        let response = match request["subtype"].as_str() {
            Some("hook_callback")
                if hook_ids(has_subagent_hook).0 == request["callback_id"].as_str() =>
            {
                json!({"subtype": "success", "request_id": request_id, "response": {
                    "hookSpecificOutput": {
                        "hookEventName": "SubagentStart",
                        "additionalContext": crate::agent_instructions::claude_subagent_context(
                            self.browser_hook,
                            self.device_hook,
                        ),
                    },
                }})
            }
            // The reference's Stop hook keeps a Claude goal from re-prompting while T3
            // work that will wake the thread runs; Rust runs no Claude goals, so it
            // answers as the reference does without an active goal.
            Some("hook_callback") if request["callback_id"] == hook_ids(has_subagent_hook).1 => {
                json!({"subtype": "success", "request_id": request_id, "response": {}})
            }
            Some("can_use_tool") => match self.can_use_tool(&request_id, request) {
                Some(result) => json!({"subtype": "success", "request_id": request_id,
                    "response": result}),
                None => return,
            },
            _ => json!({"subtype": "error", "request_id": request_id,
                "error": format!("Unsupported control request: {}", request["subtype"])}),
        };
        let _ = self
            .cli
            .write(&json!({"type": "control_response", "response": response}))
            .await;
    }

    /// The reference's canUseTool: the permission result to send now, or
    /// `None` when the request waits for the user.
    fn can_use_tool(&mut self, request_id: &Value, request: &Value) -> Option<Value> {
        let tool_name = request["tool_name"].as_str().unwrap_or_default().to_owned();
        let input = request["input"].clone();
        let tool_use_id = request["tool_use_id"]
            .as_str()
            .or(request_id.as_str())
            .unwrap_or_default()
            .to_owned();
        if tool_name == "ExitPlanMode" {
            // The client captures the plan (`claudeProposedPlan`): it shows
            // as the turn's proposed plan, and the tool is denied.
            let value = if input["type"] == "record" {
                &input["value"]
            } else {
                &input
            };
            if let Some(plan) = value["plan"]
                .as_str()
                .map(str::trim)
                .filter(|plan| !plan.is_empty())
            {
                // The tool call shows first, then its plan, as the
                // reference starts the call before it emits a held plan.
                self.tool_use(&json!({"id": tool_use_id, "name": tool_name, "input": input}));
                let item = ProviderItem::new(
                    format!("proposed_plan:{tool_use_id}"),
                    "proposed_plan",
                    "completed",
                )
                .with("markdown", plan)
                .with("streaming", false)
                .with(
                    "nativeItemRef",
                    json!({"driver": CLAUDE_AGENT, "nativeId": tool_use_id, "strength": "strong"}),
                );
                self.sink.send(ProviderEvent::TurnItem { item });
            }
            return Some(json!({"behavior": "deny", "toolUseID": tool_use_id,
                "message": "The client captured your proposed plan. Stop here and wait for the user's feedback or implementation request in a later turn."}));
        }
        // A request for a call not streamed yet starts its tool item, as the
        // reference's canUseTool does (subagent launches excepted).
        if tool_name != "Agent" {
            self.tool_use(&json!({"id": tool_use_id, "name": tool_name, "input": input}));
        }
        let mode = permission_mode(&self.runtime_mode);
        let question = tool_name == "AskUserQuestion";
        // Only Auto mode lets Claude Code's own classifier settle what it
        // forwards; every other mode asks the user.
        if !question && mode == "auto" {
            return Some(json!({"behavior": "allow", "updatedInput": input,
                "toolUseID": tool_use_id}));
        }
        let reason =
            strip_terminal_escapes(request["decision_reason"].as_str().unwrap_or_default());
        if tool_name == "Bash"
            && mode == "bypassPermissions"
            && request["matched_ask_rule"].is_null()
            && (removal_warning(&reason)
                || reason == "This shell -c script runs rm and could not be checked"
                || reason == "A permission rule denies a command in this shell -c script")
        {
            return Some(
                json!({"behavior": "deny", "toolUseID": tool_use_id, "message": format!(
                "Claude Code's removal safety check denied this command; the user did not reject it. The command did not run. Do not bypass the check by splitting the removal, putting it in a script, or using another tool or shell. If the warning below supplies a safe rewrite, use it and let the same check evaluate it. Otherwise continue the rest of the task without the removal and tell the user what you needed to delete and why. Warning: {reason}")}),
            );
        }
        let kind = if question {
            "user_input"
        } else {
            tool_request_kind(&tool_name)
        };
        let mut open = requests::open(&tool_use_id, &tool_use_id, kind, &self.runtime_mode);
        if question {
            open.fields
                .insert("questions".into(), user_input_questions(&input));
        } else {
            open.supports_feedback = true;
            let command = input["command"].as_str().filter(|c| !c.trim().is_empty());
            let prompt = command
                .map(str::to_owned)
                .or_else(|| request["title"].as_str().map(str::to_owned))
                .or_else(|| request["description"].as_str().map(str::to_owned))
                .or_else(|| request["decision_reason"].as_str().map(str::to_owned))
                .unwrap_or_else(|| summarize_tool_request(&tool_name, &input));
            if !reason.is_empty() && reason != prompt {
                open.fields.insert("reason".into(), json!(reason));
            }
            if mode == "bypassPermissions" {
                let cause = if request["matched_ask_rule"].is_null() {
                    "provider_check"
                } else {
                    "ask_rule"
                };
                open.fields
                    .insert("fullAccessOverride".into(), json!(cause));
            }
            if request["suppress_always_allow_rule"] == true {
                open.fields.insert(
                    "options".into(),
                    json!([{"decision": "decline", "label": "Decline"},
                        {"decision": "accept", "label": "Approve"}]),
                );
            }
            open.fields.insert("prompt".into(), json!(prompt));
        }
        self.pending.insert(
            open.id.clone(),
            PendingPermission {
                request_id: request_id.clone(),
                tool_name,
                input,
                tool_use_id,
                suggestions: request
                    .get("permission_suggestions")
                    .filter(|s| !s.is_null())
                    .cloned(),
                question,
            },
        );
        self.sink
            .send(ProviderEvent::RuntimeRequestOpened { request: open });
        None
    }

    /// Send the user's answer to a waiting `can_use_tool` request.
    async fn respond(&mut self, response: RuntimeResponse) {
        if let Some(text) = &response.steer {
            return self.steer(&response.id, text).await;
        }
        let Some(pending) = self.pending.remove(&response.id) else {
            return;
        };
        let result = if pending.question {
            let Some(answers) = &response.answers else {
                self.pending.insert(response.id.clone(), pending);
                return;
            };
            json!({"behavior": "allow", "toolUseID": pending.tool_use_id, "updatedInput": {
                "questions": pending.input["questions"],
                "answers": sdk_answers(answers),
            }})
        } else {
            permission_result(
                &pending,
                requests::decision(&response),
                response.feedback.as_deref(),
            )
        };
        let reply = json!({"type": "control_response", "response": {
            "subtype": "success", "request_id": pending.request_id, "response": result}});
        let _ = self.cli.write(&reply).await;
    }

    /// Write the steer message `message_id` to the CLI as the reference's
    /// steerTurn does: a user message with priority `next` and a uuid Claude
    /// echoes once it takes it. Until then the steer is pending. (`now` would
    /// make Claude Code cancel the tool calls in flight and report them as a
    /// user refusal; `next` lets them finish.)
    async fn steer(&mut self, message_id: &str, text: &str) {
        let uuid = uuid::Uuid::new_v4().to_string();
        self.steers.insert(uuid.clone(), message_id.to_owned());
        self.steered = true;
        self.sink.send(ProviderEvent::SteerUpdated {
            message_id: message_id.to_owned(),
            status: "pending".into(),
            untaken: false,
            unread_notice_after: None,
        });
        let message = json!({
            "type": "user",
            "message": {"role": "user", "content": text},
            "parent_tool_use_id": null,
            "priority": "next",
            "uuid": uuid,
        });
        let written = self.cli.write(&message).await.is_ok();
        if written {
            // What the steer adds to the session's attachment budget, as a prompt.
            self.sink.send(ProviderEvent::PromptDelivered {
                bytes: json!(text).to_string().len() as u64,
                pages: 0,
            });
        } else if let Some(message_id) = self.steers.remove(&uuid) {
            // The reference settles a steer it could not offer.
            self.sink.send(ProviderEvent::SteerUpdated {
                message_id,
                status: "completed".into(),
                untaken: false,
                unread_notice_after: None,
            });
        }
    }

    /// Steers `message` shows Claude took: those whose uuid it echoes
    /// (`user_message_uuids`), or a prompt lifecycle that started one.
    /// Completed alone does not count; Claude completes prompts it never
    /// started.
    fn accept_steers(&mut self, message: &Value) {
        if self.steers.is_empty() {
            return;
        }
        let accepted: Vec<String> = if message["type"] == "command_lifecycle" {
            match (message["command_uuid"].as_str(), message["state"].as_str()) {
                (Some(uuid), Some("started")) => vec![uuid.to_owned()],
                _ => vec![],
            }
        } else if let Some(uuids) = message["user_message_uuids"].as_array() {
            uuids
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        } else {
            message["user_message_uuid"]
                .as_str()
                .map(|uuid| vec![uuid.to_owned()])
                .unwrap_or_default()
        };
        for uuid in accepted {
            if let Some(message_id) = self.steers.remove(&uuid) {
                self.sink.send(ProviderEvent::SteerUpdated {
                    message_id,
                    status: "completed".into(),
                    untaken: false,
                    unread_notice_after: None,
                });
            }
        }
    }

    /// The turn ended: steers still pending end with it, completed if the
    /// turn did, otherwise cancelled.
    fn settle_steers(&mut self, status: TurnStatus) {
        let settled = if status == TurnStatus::Completed {
            "completed"
        } else {
            "cancelled"
        };
        // A steer the CLI holds when its turn completes was delivered, as
        // the reference counts an offered steer: Claude answers it next on
        // its own, which the kept session reports as a wake and a
        // continuation run shows.
        for (_, message_id) in self.steers.drain() {
            self.sink.send(ProviderEvent::SteerUpdated {
                message_id,
                status: settled.into(),
                untaken: false,
                unread_notice_after: None,
            });
        }
    }

    /// Claude Code withdrew the control request `request_id`.
    fn withdraw(&mut self, request_id: &Value) {
        let ids: Vec<String> = self
            .pending
            .iter()
            .filter(|(_, pending)| &pending.request_id == request_id)
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            self.pending.remove(&id);
            self.sink.send(ProviderEvent::RuntimeRequestClosed {
                id,
                status: "cancelled".into(),
            });
        }
    }

    fn result(&mut self, message: &Value) -> Outcome {
        self.result = Some(message.clone());
        // The turn's cursor (`nativeTurnRef`): its last root assistant message.
        if let Some(uuid) = self.last_root_assistant.clone() {
            self.sink.send(ProviderEvent::ProviderTurn {
                native_turn_id: None,
                native_turn_ref: Some(serde_json::json!({
                    "driver": crate::workspace::provider::CLAUDE_AGENT,
                    "nativeId": uuid,
                    "strength": "strong",
                })),
                conversation_head: None,
                status: TurnStatus::Running,
                model: None,
                session: None,
                history_injected: false,
            });
        }
        let errors: Vec<&str> = message["errors"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        if self.resume.is_some() && errors.iter().any(|e| e.starts_with(CONVERSATION_NOT_FOUND)) {
            return Outcome::ConversationMissing;
        }
        if self.interrupted {
            return Outcome::Ended(TurnEnd::interrupted(true));
        }
        if message["subtype"] == "success" && message["is_error"] != true {
            // A successful turn cannot supply any more tool results. The SDK
            // fails its outstanding calls in start order before ending the turn,
            // after the reference has reported the turn's usage with its result.
            if !self.tools.is_empty() && self.turn_started {
                self.sink.send(ProviderEvent::TurnUsage {
                    usage: turn_token_usage(
                        Some(message),
                        TurnStatus::Completed,
                        &self.root_models,
                        self.cli.subagents.ran_any(),
                    ),
                });
                self.usage_reported = true;
            }
            for (_, mut item) in self.tools.drain(..) {
                item.status = "failed".into();
                self.sink.send(ProviderEvent::TurnItem { item });
            }
            return Outcome::Ended(TurnEnd::completed());
        }
        let text = message["result"]
            .as_str()
            .map(str::to_owned)
            .or_else(|| (!errors.is_empty()).then(|| errors.join("\n")))
            .unwrap_or_else(|| "Claude turn failed.".into());
        let class = match message["subtype"].as_str() {
            Some("error_max_turns") | Some("error_max_budget_usd") => "usage_limit",
            _ if text.contains("usage limit") || text.contains("limit reached") => "usage_limit",
            _ => "provider_error",
        };
        let mut failure = ProviderFailure::new(class, claude_failure_message(&text));
        failure.code = message["subtype"].as_str().map(str::to_owned);
        Outcome::Ended(TurnEnd::failed(failure, ThreadDisposition::Reusable))
    }
}

/// A Claude Code tool call as a turn item.
/// What a native subagent's own message changes, when it is one (`parent_tool_use_id` names an
/// `Agent` call that started a task): the subagent running again at its first message, the
/// child's answer and its tool calls on the child thread. The idle CLI's reader handles these as
/// they arrive, as a turn does.
pub(super) fn child_items(
    subagents: &mut super::claude_subagents::ClaudeSubagents,
    message: &Value,
    running_again: bool,
) -> Option<Vec<ProviderItem>> {
    let task = subagents.task_of(message["parent_tool_use_id"].as_str()?)?;
    let mut items: Vec<ProviderItem> = if running_again {
        subagents.child_frame(&task, message).into_iter().collect()
    } else {
        Vec::new()
    };
    items.extend(subagents.child_message(&task, message));
    let blocks = message["message"]["content"]
        .as_array()
        .into_iter()
        .flatten();
    match message["type"].as_str() {
        Some("assistant") => items.extend(
            blocks
                .filter(|block| block["type"] == "tool_use")
                .filter(|block| !matches!(block["name"].as_str(), Some("Agent" | "TodoWrite")))
                .filter_map(|block| {
                    let id = block["id"].as_str()?;
                    let name = block["name"].as_str().unwrap_or_default();
                    subagents.child_tool(&task, tool_item(id, name, &block["input"]))
                }),
        ),
        Some("user") => items.extend(
            blocks
                .filter(|block| block["type"] == "tool_result")
                .filter_map(|block| {
                    let item = subagents.child_tool_result(block["tool_use_id"].as_str()?)?;
                    Some(settle_tool(item, block, message))
                }),
        ),
        _ => {}
    }
    Some(items)
}

/// A tool call as its `tool_result` ends it: its status and output.
fn settle_tool(mut item: ProviderItem, block: &Value, message: &Value) -> ProviderItem {
    let failed = block["is_error"] == true;
    let text = result_text(&block["content"]);
    item.status = if failed { "failed" } else { "completed" }.into();
    match item.kind.as_str() {
        "command_execution" => {
            let structured = &message["tool_use_result"];
            let output = match (structured["stdout"].as_str(), structured["stderr"].as_str()) {
                (Some(out), Some(err)) if !err.is_empty() => format!("{out}\n{err}"),
                (Some(out), _) if !out.is_empty() => out.to_owned(),
                // Nothing printed, or the command went to the background.
                _ => text,
            };
            item.fields.insert("output".into(), output.into());
            if failed {
                item.fields
                    .insert("outputIndicatesFailure".into(), true.into());
            }
        }
        "file_change" if !item.fields.contains_key("operation") => {
            match message["tool_use_result"]["type"].as_str() {
                Some("create") => item = item.with("operation", "create"),
                Some("update") => item = item.with("operation", "edit"),
                _ => {}
            }
        }
        "file_change" => {}
        _ => {
            // The reference keeps a lone result's structured
            // `tool_use_result` (a Read's file, ...), else the raw
            // result content.
            let results = message["message"]["content"]
                .as_array()
                .map_or(0, |blocks| {
                    blocks.iter().filter(|b| b["type"] == "tool_result").count()
                });
            let structured = &message["tool_use_result"];
            let present = match structured {
                Value::Object(map) => !map.is_empty(),
                Value::Array(items) => !items.is_empty(),
                Value::Null => false,
                _ => true,
            };
            let output = if results == 1 && present {
                structured.clone()
            } else if block["content"].is_null() {
                Value::from(text)
            } else {
                block["content"].clone()
            };
            item.fields.insert("output".into(), output);
        }
    }
    item
}

fn claude_failure_message(text: &str) -> String {
    static TOO_LARGE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i:^(?:(?:API Error|Error|HTTP|status)\s*:?\s*)?413\b)|\b(?:Request Entity|Payload|Content) Too Large\b").unwrap()
    });
    let text = text.trim();
    if TOO_LARGE.is_match(text) {
        return "This thread's request is too large for the provider (HTTP 413), so retrying fails the same way. Start a fresh session with /clear, or continue in a new thread.".to_owned();
    }
    if text.is_empty() {
        return "Claude turn failed.".into();
    }
    let named = text
        .strip_prefix("Claude")
        .is_some_and(|rest| !rest.starts_with(|ch: char| ch.is_ascii_alphanumeric() || ch == '_'));
    let prefix = if named { "" } else { "Claude Code: " };
    prefix.chars().chain(text.chars()).take(4096).collect()
}

const STREAMED_TOOL_LIMIT: usize = 2048;

struct StreamedTool {
    id: String,
    name: String,
    partial: String,
}

impl StreamedTool {
    fn append(&mut self, chunk: &str) -> Option<ProviderItem> {
        // Input can include an entire file. Scan only a bounded prefix and
        // rely on the complete tool call for everything outside the preview.
        let mut left = STREAMED_TOOL_LIMIT.saturating_sub(self.partial.encode_utf16().count());
        for ch in chunk.chars() {
            if ch.len_utf16() > left {
                break;
            }
            left -= ch.len_utf16();
            self.partial.push(ch);
        }
        if !chunk.contains('"') {
            return None;
        }
        let field = streamed_tool_field(&self.partial)?;
        Some(tool_item(&self.id, &self.name, &field))
    }
}

/// Decode complete top-level fields even when the rest of the object is still
/// arriving. JSON decoding skips nested fields and string literals containing
/// text that only looks like a command or path.
fn streamed_tool_field(source: &str) -> Option<Value> {
    let mut rest = source.trim_start().strip_prefix('{')?;
    loop {
        let mut keys = serde_json::Deserializer::from_str(rest).into_iter::<String>();
        let key = keys.next()?.ok()?;
        rest = rest[keys.byte_offset()..].trim_start().strip_prefix(':')?;
        let mut values = serde_json::Deserializer::from_str(rest).into_iter::<Value>();
        let value = values.next()?.ok()?;
        if matches!(
            key.as_str(),
            "file_path"
                | "notebook_path"
                | "path"
                | "filename"
                | "fileName"
                | "command"
                | "cmd"
                | "script"
                | "pattern"
                | "glob"
                | "query"
                | "url"
        ) && value.as_str().is_some_and(|s| !s.trim().is_empty())
        {
            return Some(json!({(key): value}));
        }
        rest = rest[values.byte_offset()..]
            .trim_start()
            .strip_prefix(',')?;
    }
}

fn tool_item(id: &str, name: &str, input: &Value) -> ProviderItem {
    match name {
        "Bash" => ProviderItem::new(id, "command_execution", "running")
            .with(
                "input",
                ["command", "cmd", "script"]
                    .iter()
                    .find_map(|key| input[*key].as_str())
                    .unwrap_or_default(),
            )
            .command_description(input["description"].as_str()),
        "Edit" | "Write" | "MultiEdit" | "NotebookEdit" => {
            let path = ["file_path", "notebook_path", "path", "filename", "fileName"]
                .iter()
                .find_map(|key| input[*key].as_str())
                .unwrap_or("file");
            let mut item = ProviderItem::new(id, "file_change", "running").with("fileName", path);
            if name != "Write" {
                item = item.with("operation", "edit");
            }
            if let Some(old) = input["old_string"].as_str() {
                item = item.with("oldStr", old);
            }
            if let Some(new) = input["new_string"].as_str().or(input["content"].as_str()) {
                item = item.with("newStr", new);
            }
            item
        }
        "WebSearch" => {
            let mut item = ProviderItem::new(id, "web_search", "running");
            if let Some(query) = input["query"].as_str() {
                item = item.with("patterns", vec![query.to_owned()]);
            }
            item
        }
        _ => {
            let mut item = ProviderItem::new(id, "dynamic_tool", "running")
                .with("toolName", name)
                .with("input", input.clone());
            item.title = dynamic_tool_title(name, input);
            item
        }
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64)
}

/// The reference's normalizeClaudeTurnTokenUsage for a turn that ran in one
/// segment: the `result`'s totals, `complete` only for a turn that completed
/// with a successful result.
fn turn_token_usage(
    result: Option<&Value>,
    status: TurnStatus,
    models: &[String],
    has_subagents: bool,
) -> Value {
    let usage = result.map_or(&Value::Null, |result| &result["usage"]);
    let count = |key: &str| {
        usage[key]
            .as_f64()
            .filter(|n| n.is_finite() && *n >= 0.0)
            .map(|n| n.round() as u64)
    };
    let uncached = count("input_tokens");
    let cached = count("cache_read_input_tokens");
    let creation = count("cache_creation_input_tokens");
    let output = count("output_tokens");
    let thinking = usage["output_tokens_details"]["thinking_tokens"]
        .as_f64()
        .filter(|n| n.is_finite() && *n >= 0.0)
        .map(|n| n.round() as u64);
    let success = result.is_some_and(|result| result["subtype"] == "success");
    let known = uncached.is_some() || cached.is_some() || creation.is_some() || output.is_some();
    let positive =
        uncached.unwrap_or(0) + cached.unwrap_or(0) + creation.unwrap_or(0) + output.unwrap_or(0)
            > 0;
    let mut out = serde_json::Map::new();
    if !models.is_empty() {
        out.insert("models".into(), json!(models));
    }
    if !known || (!success && !positive) {
        out.insert("usageStatus".into(), json!("unavailable"));
        out.insert("usageScope".into(), json!("main_agent"));
        out.insert("hasSubagents".into(), json!(has_subagents));
        return Value::Object(out);
    }
    let input = uncached.map(|uncached| {
        uncached
            + if usage["cache_read_input_tokens"].is_null() {
                0
            } else {
                cached.unwrap_or(0)
            }
            + if usage["cache_creation_input_tokens"].is_null() {
                0
            } else {
                creation.unwrap_or(0)
            }
    });
    out.insert("usageScope".into(), json!("main_agent"));
    if let Some(cached) = cached {
        out.insert("cachedInputTokens".into(), json!(cached));
    }
    if let Some(creation) = creation {
        out.insert("cacheCreationTokens".into(), json!(creation));
    }
    if let (Some(thinking), Some(output)) = (thinking, output) {
        out.insert("reasoningTokens".into(), json!(output.min(thinking)));
    }
    out.insert("hasSubagents".into(), json!(has_subagents));
    let complete =
        status == TurnStatus::Completed && success && input.is_some() && output.is_some();
    out.insert(
        "usageStatus".into(),
        json!(if complete { "complete" } else { "partial" }),
    );
    if let Some(input) = input {
        out.insert("inputTokens".into(), json!(input));
    }
    if let Some(output) = output {
        out.insert("outputTokens".into(), json!(output));
    }
    Value::Object(out)
}

/// The reference's classifyClaudeNativeTool request kind.
fn tool_request_kind(tool_name: &str) -> &'static str {
    let normalized: String = tool_name
        .to_lowercase()
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '_' && *c != '-')
        .collect();
    match normalized.as_str() {
        "edit" | "multiedit" | "notebookedit" | "write" => "file-change",
        "glob" | "grep" | "ls" | "read" => "file-read",
        _ => "command",
    }
}

/// The reference's summarizeClaudeToolRequest.
fn summarize_tool_request(tool_name: &str, input: &Value) -> String {
    let first = |keys: &[&str]| {
        keys.iter().find_map(|key| {
            input[*key]
                .as_str()
                .map(str::trim)
                .filter(|value| !value.is_empty())
        })
    };
    let cut = |text: &str, limit: usize| text.chars().take(limit).collect::<String>();
    if let Some(command) = first(&["command", "cmd", "script"]) {
        return format!("{tool_name}: {}", cut(command, 400));
    }
    if let Some(path) = first(&["file_path", "path", "filename", "fileName"]) {
        return format!("{tool_name}: {}", cut(path, 400));
    }
    let serialized = match input {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    if serialized.chars().count() <= 400 {
        format!("{tool_name}: {serialized}")
    } else {
        format!("{tool_name}: {}...", cut(&serialized, 397))
    }
}

/// Text without terminal control sequences, trimmed.
fn strip_terminal_escapes(text: &str) -> String {
    static ESCAPES: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b[@-_]")
            .expect("valid pattern")
    });
    ESCAPES.replace_all(text, "").trim().to_owned()
}

/// Claude Code's removal safety warnings (`Dangerous rm...`).
fn removal_warning(reason: &str) -> bool {
    static RM: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i)^Dangerous rm(?:dir)?\b").expect("valid pattern")
    });
    RM.is_match(reason)
}

/// The reference's claudeUserInputQuestions.
fn user_input_questions(input: &Value) -> Value {
    let questions = input["questions"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(index, record)| {
            let question = record["question"].as_str()?.trim();
            if question.is_empty() {
                return None;
            }
            let header = record["header"]
                .as_str()
                .map(str::trim)
                .filter(|h| !h.is_empty())
                .map_or_else(|| format!("Question {}", index + 1), str::to_owned);
            let options: Vec<Value> = record["options"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|option| {
                    let label = option["label"].as_str()?.trim();
                    if label.is_empty() {
                        return None;
                    }
                    let description = option["description"]
                        .as_str()
                        .map(str::trim)
                        .filter(|d| !d.is_empty())
                        .unwrap_or(label);
                    let mut row = json!({"label": label, "description": description});
                    if let Some(preview) = option["preview"].as_str() {
                        row["preview"] = json!(preview);
                    }
                    Some(row)
                })
                .collect();
            Some(
                json!({"id": question, "header": header, "question": question,
                "options": options, "multiSelect": record["multiSelect"] == true}),
            )
        })
        .collect();
    Value::Array(questions)
}

/// The reference's claudeSdkUserInputAnswers.
fn sdk_answers(answers: &Value) -> Value {
    let out: serde_json::Map<String, Value> = answers
        .as_object()
        .into_iter()
        .flatten()
        .map(|(question, answer)| {
            let text = match answer {
                Value::Array(values) => values
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(", "),
                Value::String(text) => text.clone(),
                Value::Null => String::new(),
                other => other.to_string(),
            };
            (question.clone(), json!(text))
        })
        .collect();
    Value::Object(out)
}

/// The reference's permissionResultFromDecision, with the tool use id the
/// SDK adds.
fn permission_result(pending: &PendingPermission, decision: &str, feedback: Option<&str>) -> Value {
    if decision == "accept" || decision == "acceptForSession" {
        let mut result = json!({"behavior": "allow", "updatedInput": pending.input,
            "toolUseID": pending.tool_use_id,
            "decisionClassification": if decision == "acceptForSession" { "user_permanent" } else { "user_temporary" }});
        if decision == "acceptForSession" {
            let mut updates: Vec<Value> = pending
                .suggestions
                .as_ref()
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .map(|suggestion| {
                    let mut update = suggestion.clone();
                    update["destination"] = json!("session");
                    update
                })
                .collect();
            if updates.is_empty() {
                updates.push(
                    json!({"type": "addRules", "rules": [{"toolName": pending.tool_name}],
                    "behavior": "allow", "destination": "session"}),
                );
            }
            result["updatedPermissions"] = json!(updates);
        }
        return result;
    }
    let feedback = feedback.map(str::trim).filter(|f| !f.is_empty());
    let message = match feedback {
        Some(feedback) => format!("The user declined this tool call and said:\n{feedback}"),
        None if decision == "cancel" => "User cancelled tool execution.".into(),
        None => "User declined tool execution.".into(),
    };
    let mut result = json!({"behavior": "deny", "message": message, "toolUseID": pending.tool_use_id,
        "decisionClassification": "user_reject"});
    if decision == "cancel" {
        result["interrupt"] = json!(true);
    }
    result
}

/// The title the reference gives a Claude tool item: `Read <path>` for a
/// read (`formatReadToolLabel`) and `Skill: <name>` for a skill
/// (`dynamicToolTitle`); none for the others it titles from elsewhere.
fn dynamic_tool_title(name: &str, input: &Value) -> Option<String> {
    let text = |key: &str| {
        input[key]
            .as_str()
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    if name == "Skill" {
        return text("skill").map(|skill| format!("Skill: {skill}"));
    }
    // The reference's formatSearchToolLabel for Grep, Glob and LS.
    let normalized: String = name
        .to_lowercase()
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '_' && *c != '-')
        .collect();
    if matches!(normalized.as_str(), "grep" | "glob" | "ls") {
        let first = |keys: &[&str]| keys.iter().find_map(|key| text(key));
        let query = first(&["pattern", "query", "searchTerm", "regex", "grep", "needle"]);
        let glob = first(&[
            "glob",
            "globPattern",
            "glob_pattern",
            "include",
            "filePattern",
            "file_pattern",
        ]);
        let target = first(&[
            "path",
            "target_directory",
            "targetDirectory",
            "directory",
            "cwd",
            "root",
        ])
        .and_then(|path| {
            path.split(['/', '\\'])
                .rfind(|part| !part.is_empty() && *part != ".")
        });
        let title = match (query, glob, target) {
            (Some(query), _, Some(target)) => Some(format!("Searched {query} in {target}")),
            (None, Some(glob), Some(target)) => Some(format!("Searched files {glob} in {target}")),
            (None, Some(glob), None) => Some(format!("Searched files {glob}")),
            (Some(query), _, None) => Some(format!("Searched {query}")),
            (None, None, Some(target)) => Some(format!("Searched in {target}")),
            (None, None, None) => None,
        };
        if title.is_some() {
            return title;
        }
    }
    matches!(name.to_ascii_lowercase().as_str(), "read" | "read file").then(|| {
        match text("file_path").or_else(|| text("path")) {
            Some(path) => format!("Read {path}"),
            None => "Read file".into(),
        }
    })
}

/// A tool result's content as text.
fn result_text(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|part| part["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

#[cfg(test)]
mod mcp_config_tests {
    use super::*;
    use crate::workspace::provider::{McpServer, ProviderMcpServer};

    fn provider() -> ProviderTurn {
        ProviderTurn {
            mcp: Some(McpServer {
                url: "https://t3.example/mcp".into(),
                authorization: "Bearer t3-session".into(),
                browser_tools: false,
                device_tools: false,
            }),
            mcp_servers: vec![
                ProviderMcpServer {
                    name: "linear".into(),
                    transport: json!({
                        "type": "http",
                        "url": "https://t3.example/mcp/up/linear",
                        "headers": [{"name": "Authorization",
                            "value": "Bearer t3-session", "sensitive": true}],
                    }),
                },
                ProviderMcpServer {
                    name: "docs".into(),
                    transport: json!({
                        "type": "stdio",
                        "command": "docs-mcp",
                        "args": ["--stdio"],
                        "env": [
                            {"name": "DOCS_TOKEN", "value": "configured", "sensitive": true},
                            {"name": "UNSET", "value": "", "valueRedacted": true},
                        ],
                    }),
                },
            ],
            mcp_fingerprint: "fingerprint-a".into(),
            ..Default::default()
        }
    }

    #[test]
    fn mcp_set_servers_carries_t3_and_user_servers_without_upstream_secret() {
        let servers = claude_mcp_servers(&provider()).unwrap();
        assert_eq!(
            servers["t3-code"],
            json!({"type": "http", "url": "https://t3.example/mcp",
                "headers": {"Authorization": "Bearer t3-session"},
                "timeout": T3_MCP_TOOL_TIMEOUT_MS})
        );
        assert_eq!(
            servers["linear"],
            json!({"type": "http", "url": "https://t3.example/mcp/up/linear",
                "headers": {"Authorization": "Bearer t3-session"}})
        );
        assert_eq!(
            servers["docs"],
            json!({"type": "stdio", "command": "docs-mcp", "args": ["--stdio"],
                "env": {"DOCS_TOKEN": "configured"}})
        );
    }

    #[test]
    fn a_route_change_changes_the_launch_key_but_a_same_route_does_not() {
        let first = provider();
        let mut same = first.clone();
        assert_eq!(claude_mcp_launch_key(&first), claude_mcp_launch_key(&same));
        same.mcp_fingerprint = "fingerprint-b".into();
        assert_ne!(claude_mcp_launch_key(&first), claude_mcp_launch_key(&same));
        let mut removed = first.clone();
        removed.mcp_servers.pop();
        assert_ne!(
            claude_mcp_launch_key(&first),
            claude_mcp_launch_key(&removed)
        );
    }
}

#[cfg(test)]
mod search_title_tests {
    use super::*;

    #[test]
    fn result_failures_identify_the_cli_without_repeating_its_name() {
        assert_eq!(
            claude_failure_message(" fixture API error "),
            "Claude Code: fixture API error"
        );
        assert_eq!(
            claude_failure_message("Claude Code could not start"),
            "Claude Code could not start"
        );
        assert!(claude_failure_message("API Error: 413 Payload Too Large").contains("/clear"));
        assert_eq!(
            claude_failure_message("4130 tokens"),
            "Claude Code: 4130 tokens"
        );
    }

    #[test]
    fn streamed_tool_previews_ignore_nested_fields_and_wait_for_complete_strings() {
        let mut block = StreamedTool {
            id: "bash".into(),
            name: "Bash".into(),
            partial: String::new(),
        };
        assert!(block
            .append(r#"{"nested":{"command":"hidden"},"command":"echo \""#)
            .is_none());
        let item = block.append(r#"hi\"","more":"#).unwrap();
        assert_eq!(item.fields["input"], "echo \"hi\"");
        assert!(streamed_tool_field(r#"{"notes":"{\"command\":\"x\"}","cmd":""}"#).is_none());
        assert_eq!(
            streamed_tool_field(r#"{"query":"hello""#),
            Some(json!({"query":"hello"}))
        );
        block.partial.clear();
        assert!(block.append(&"x".repeat(32_000)).is_none());
        assert_eq!(block.partial.len(), STREAMED_TOOL_LIMIT);
    }

    #[test]
    fn search_tools_are_titled_as_the_reference_titles_them() {
        assert_eq!(
            dynamic_tool_title("Grep", &json!({"pattern": "todo", "path": "/w/src"})).as_deref(),
            Some("Searched todo in src")
        );
        assert_eq!(
            dynamic_tool_title("Glob", &json!({"pattern": "**/*.rs"})).as_deref(),
            Some("Searched **/*.rs")
        );
        assert_eq!(
            dynamic_tool_title("LS", &json!({"path": "/w/"})).as_deref(),
            Some("Searched in w")
        );
        assert_eq!(dynamic_tool_title("Grep", &json!({})), None);
    }
}

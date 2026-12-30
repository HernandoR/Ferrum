//! Codex turns over `codex app-server` (JSON-RPC lines on stdio), as the
//! reference's Codex adapter runs them.
use super::requests;
use super::{
    cancelled, codex_crashed, next_response, program, sleep_until, Cli, Launch, Sink, TurnEnd,
};
use crate::mcp_gateway::relay::{codex_mcp_startup_needs_sign_in, codex_mcp_startup_notice};
use crate::workspace::provider::{
    mcp_variable_record, PlanStep, ProviderFailure, ProviderItem, ProviderTurn, RuntimeResponse,
    ThreadDisposition, TokenUsage, TurnStatus, CODEX, PROVIDER_RETRY_ITEM,
};
use crate::workspace::{ProviderEvent, TurnSpec};
use serde_json::{json, Value};

/// A T3 tool such as `request_secret` can wait an hour; Codex's MCP timeout stays above that.
const T3_MCP_TOOL_TIMEOUT_SEC: u64 = 65 * 60;
/// T3 tools Codex must call directly, never from Code Mode (`t3-code-direct`).
const DIRECT_ONLY_T3_TOOLS: [&str; 2] = ["t3_thread_wait", "delegate_task"];
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

use crate::environment::SERVER_VERSION;

/// How long an interrupted turn may take to report that it stopped.
const INTERRUPT_GRACE: Duration = Duration::from_secs(5);

/// The reference's PROVIDER_RETRY_BUDGET_MS: the longest a turn may stay in
/// provider retries before it is stopped as failed. Codex waits for the
/// network without limit, so counting attempts alone never ends a turn.
const PROVIDER_RETRY_BUDGET: Duration = Duration::from_secs(10 * 60);

/// The retry budget of `spec`'s turn; tests shorten it.
fn retry_budget(spec: &TurnSpec) -> Duration {
    #[cfg(test)]
    if let Some(ms) = spec
        .env
        .iter()
        .find(|(key, _)| key == "TEST_PROVIDER_RETRY_BUDGET_MS")
        .and_then(|(_, ms)| ms.parse().ok())
    {
        return Duration::from_millis(ms);
    }
    let _ = spec;
    PROVIDER_RETRY_BUDGET
}

/// How long a stopped turn goes on recording its subagents' ends.
const CHILDREN_AFTER_STOP: Duration = Duration::from_secs(5);

pub(super) async fn run(
    spec: TurnSpec,
    provider: ProviderTurn,
    cancel: oneshot::Receiver<()>,
    responses: mpsc::UnboundedReceiver<RuntimeResponse>,
    sink: Sink,
    servers: std::sync::Arc<super::codex_server::Registry>,
    gateway: super::ProviderGateway,
) {
    let cli = match super::codex_server::acquire(&servers, &spec, &provider, &sink.log) {
        Ok(cli) => cli,
        Err(_) => {
            // The reference's CodexAppServerSpawnError.
            let binary = program(&provider.binary_path, "codex");
            let failure = ProviderFailure::new(
                "provider_error",
                format!(
                    "Failed to spawn Codex App Server process for command: {binary} app-server"
                ),
            );
            return sink.finish(TurnEnd::failed(failure, ThreadDisposition::Reusable));
        }
    };
    let mut session = Session {
        cli,
        sink: sink.clone(),
        cancel: Some(cancel),
        cancelled: false,
        responses,
        runtime_mode: provider.runtime_mode().to_owned(),
        pending: HashMap::new(),
        pending_steers: HashMap::new(),
        file_changes: HashMap::new(),
        subagents: Default::default(),
        stopped: false,
        stopped_child_turns: Default::default(),
        child_interrupts: Vec::new(),
        child_reads: HashMap::new(),
        usage_baseline: None,
        rate_limits: None,
        turn_usage: TurnUsage::default(),
        reported_model: None,
        thread_id: None,
        app_thread_id: provider.app_thread_id.clone(),
        turn_key: provider
            .turn_ordinal
            .map_or_else(|| "turn".to_owned(), |ordinal| ordinal.to_string()),
        gateway,
        history_injected: false,
        turn_id: None,
        terminal: None,
        last_error: None,
        retry: None,
        recovered_retries: 0,
        retry_budget: retry_budget(&spec),
        stalled: None,
    };
    let end = session.turn(&spec, &provider).await;
    // A thread whose turn failed resumes on its next turn, as the
    // reference forgets what it loaded.
    if end.status == TurnStatus::Failed {
        if let Some(thread) = session.thread_id.as_deref() {
            session.cli.server.mark_loaded(thread, None);
        }
    }
    // Subagents still running after a completed turn report to the thread's
    // next turn, and one that ends wakes it.
    if end.status == TurnStatus::Completed {
        if let Some(thread) = session.thread_id.clone() {
            let subagents = std::mem::take(&mut session.subagents);
            session
                .cli
                .carry(&provider.app_thread_id, &thread, subagents);
        }
    } else if !session.subagents.running().is_empty() {
        // A stopped (or failed) parent stops its subagents too: its run ends now, and what
        // Codex then reports of the children (their turns ending) is still theirs, for a
        // moment, as the reference goes on recording them. No wake follows.
        let exit = sink.terminate(end);
        session.stopped = true;
        session.follow_children(CHILDREN_AFTER_STOP).await;
        drop(session);
        sink.exited(exit);
        return;
    }
    // The app-server stays for the instance's next turns.
    drop(session);
    sink.finish(end);
}

/// How long listing Codex's models may take, start-up included.
const MODEL_LIST_TIMEOUT: Duration = Duration::from_secs(20);

/// Codex's `model/list` entries, every page, from an app-server launched as
/// a turn of `spec` would launch it.
pub(super) async fn list_models(
    spec: &TurnSpec,
    provider: &ProviderTurn,
) -> anyhow::Result<Vec<Value>> {
    let binary = program(&provider.binary_path, "codex");
    let mut args = vec!["app-server".to_string()];
    args.extend(provider.launch_args.iter().cloned());
    let mut cli = Cli::spawn(
        spec,
        Launch {
            program: binary.clone(),
            args,
            home_var: "CODEX_HOME",
            home: &provider.home_path,
            extra_env: vec![(
                "CODEX_INTERNAL_ORIGINATOR_OVERRIDE".into(),
                "T3 Code".into(),
            )],
            log: None,
        },
    )
    .map_err(|e| anyhow::anyhow!("could not start {binary} app-server: {e}"))?;
    let listed = tokio::time::timeout(MODEL_LIST_TIMEOUT, async {
        let mut next_id = 1u64;
        let mut call = async |cli: &mut Cli, method: &str, params: Value| {
            let id = next_id;
            next_id += 1;
            cli.write(&json!({"id": id, "method": method, "params": params}))
                .await?;
            while let Some(line) = cli.next_line().await {
                let Ok(message) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                if message.get("method").is_none() && message["id"].as_u64() == Some(id) {
                    return match message.get("error") {
                        Some(error) => Err(anyhow::anyhow!(
                            "{method}: {}",
                            error["message"].as_str().unwrap_or("Codex refused it")
                        )),
                        None => Ok(message["result"].clone()),
                    };
                }
            }
            Err(anyhow::anyhow!("Codex closed before answering {method}"))
        };
        call(
            &mut cli,
            "initialize",
            json!({"clientInfo": {"name": "T3 Code", "title": "T3 Code", "version": SERVER_VERSION},
                "capabilities": {"experimentalApi": true}}),
        )
        .await?;
        cli.write(&json!({"method": "initialized"})).await?;
        let mut models = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let params = match &cursor {
                Some(cursor) => json!({"cursor": cursor}),
                None => json!({}),
            };
            let page = call(&mut cli, "model/list", params).await?;
            models.extend(page["data"].as_array().cloned().unwrap_or_default());
            cursor = page["nextCursor"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(str::to_owned);
            if cursor.is_none() {
                break Ok::<_, anyhow::Error>(models);
            }
        }
    })
    .await;
    cli.stop().await;
    listed.map_err(|_| anyhow::anyhow!("Codex did not list its models in time"))?
}

struct Session {
    cli: super::codex_server::Conn,
    sink: Sink,
    cancel: Option<oneshot::Receiver<()>>,
    cancelled: bool,
    /// Answers to the turn's runtime requests.
    responses: mpsc::UnboundedReceiver<RuntimeResponse>,
    runtime_mode: String,
    /// Requests waiting for the user, by request id.
    pending: HashMap<String, Pending>,
    /// Steers sent to Codex (`turn/steer`) whose userMessage has not been
    /// confirmed yet, by clientUserMessageId (`message_id -> rpc_id`).
    pending_steers: HashMap<String, u64>,
    /// Each file change item's changes by path, for approval prompts.
    file_changes: HashMap<String, Value>,
    /// The native subagents the turn spawned, by their child thread.
    subagents: super::codex_subagents::Subagents,
    /// The turn ended interrupted or failed: a child turn that starts now is stopped at once.
    stopped: bool,
    /// Child turns stopped as they started, recorded nowhere.
    stopped_child_turns: std::collections::HashSet<String>,
    /// Child turns to ask Codex to stop.
    child_interrupts: Vec<(String, String)>,
    /// Requests reading a child's model (`thread/read`, then `thread/resume`), by request id:
    /// the child and whether this is the resume.
    child_reads: HashMap<u64, (String, bool)>,
    /// The rate limits Codex last reported (`account/rateLimits/updated`).
    rate_limits: Option<Value>,
    /// The thread-wide token totals Codex last reported.
    usage_baseline: Option<Breakdown>,
    /// What this turn used so far.
    turn_usage: TurnUsage,
    /// Model reported by Codex on `thread/resume`, `thread/settings/updated`,
    /// or `model/rerouted` (`reportedTurnModel`).
    reported_model: Option<String>,
    thread_id: Option<String>,
    /// The app thread this turn belongs to, for its MCP sign-in notices.
    app_thread_id: String,
    /// This turn's key in the thread, naming its sign-in notice items.
    turn_key: String,
    /// The gateway's sign-in-required state, for failed routed servers.
    gateway: super::ProviderGateway,
    /// The turn's context handoff went to the thread with
    /// `thread/inject_items` (reported on its provider turn).
    history_injected: bool,
    turn_id: Option<String>,
    /// `turn/completed` for our turn, once it arrived.
    terminal: Option<Value>,
    /// The last error Codex reported without retrying
    /// (`latestProviderFailure`).
    last_error: Option<Notice>,
    /// The retry Codex is in, shown as a provider retry item.
    retry: Option<ProviderRetry>,
    /// How many retries the turn recovered from; each later retry gets its
    /// own item.
    recovered_retries: u32,
    /// How long a retry may last before the turn fails.
    retry_budget: Duration,
    /// The failure a retry that outlasted its budget ends the turn with,
    /// once it asked Codex to stop.
    stalled: Option<ProviderFailure>,
}

/// An `error` notification's failure, with what Codex said
/// (`latestProviderFailure`).
#[derive(Clone)]
struct Notice {
    native_message: String,
    native_code: Option<String>,
    error_info: Value,
    failure: ProviderFailure,
}

/// The reference's ActiveCodexProviderRetry: a retry Codex announced
/// (`error` with `willRetry`) and has not recovered from.
struct ProviderRetry {
    notice: Notice,
    /// The notice's details, which a turn that fails with them repeats.
    native_details: String,
    attempt: u64,
    max_attempts: Option<u64>,
    /// The turn item's id ([`PROVIDER_RETRY_ITEM`]), one per retry the turn
    /// recovered from before, which the projection names as the reference
    /// does (`codexFailureItemKey`).
    item_id: String,
    /// When the retry fails the turn (`failStalledProviderRetry`): its budget
    /// counts from the first notice, which later notices cannot extend.
    deadline: tokio::time::Instant,
}

impl ProviderRetry {
    /// The reference's codexRetryTurnItem, which the projection completes.
    fn item(&self, status: &str) -> ProviderItem {
        let failure = &self.notice.failure;
        ProviderItem::new(&self.item_id, "error", status)
            .with(
                "failure",
                json!({"class": failure.class, "message": failure.message,
                    "code": failure.code, "retryable": failure.retryable}),
            )
            .with(
                "retry",
                json!({"attempt": self.attempt, "maxAttempts": self.max_attempts,
                    "retryDelayMs": null}),
            )
    }
}

/// Token counts as Codex reports them (`total` or `last`).
#[derive(Clone, Copy, Default)]
struct Breakdown {
    input: u64,
    cached: u64,
    cache_creation: Option<u64>,
    output: u64,
    reasoning: u64,
}

impl Breakdown {
    fn of(usage: &Value) -> Self {
        let count = |key: &str| usage[key].as_i64().unwrap_or(0).max(0) as u64;
        Self {
            input: count("inputTokens"),
            cached: count("cachedInputTokens"),
            cache_creation: usage["cacheWriteInputTokens"].as_u64(),
            output: count("outputTokens"),
            reasoning: count("reasoningOutputTokens"),
        }
    }
}

/// The reference's CodexTurnTokenUsage accumulator.
#[derive(Default)]
struct TurnUsage {
    input: u64,
    cached: u64,
    cache_creation: Option<u64>,
    output: u64,
    reasoning: u64,
    observed: bool,
    /// The turn spawned a native subagent (`markSubagentUsage`).
    has_subagents: bool,
}

impl TurnUsage {
    fn new() -> Self {
        Self {
            cache_creation: Some(0),
            ..Self::default()
        }
    }

    /// Add the growth from `previous` to `current` (thread-wide totals),
    /// or `last` when there is no usable baseline.
    fn add(&mut self, previous: Option<Breakdown>, current: Breakdown, last: Breakdown) {
        let delta = match previous {
            Some(previous)
                if current.input >= previous.input
                    && current.cached >= previous.cached
                    && current.output >= previous.output
                    && current.reasoning >= previous.reasoning =>
            {
                Breakdown {
                    input: current.input - previous.input,
                    cached: current.cached - previous.cached,
                    cache_creation: match (current.cache_creation, previous.cache_creation) {
                        (Some(now), Some(before)) if now >= before => Some(now - before),
                        _ => None,
                    },
                    output: current.output - previous.output,
                    reasoning: current.reasoning - previous.reasoning,
                }
            }
            _ => last,
        };
        if delta.input > 0 || delta.cached > 0 || delta.output > 0 || delta.reasoning > 0 {
            self.observed = true;
        }
        self.input += delta.input;
        self.cached += delta.cached;
        self.output += delta.output;
        self.reasoning += delta.reasoning;
        self.cache_creation = match (self.cache_creation, delta.cache_creation) {
            (Some(sum), Some(more)) => Some(sum + more),
            _ => None,
        };
    }

    /// The reference's completeCodexTurnTokenUsage.
    fn complete(&self, completed: bool, model: Option<&str>) -> Value {
        if !self.observed {
            let mut usage = json!({"usageStatus": "unavailable", "usageScope": "main_agent",
                "hasSubagents": self.has_subagents});
            if let Some(model) = model {
                usage["models"] = json!([model]);
            }
            return usage;
        }
        let mut usage = json!({
            "usageStatus": if completed { "complete" } else { "partial" },
            "usageScope": "main_agent",
            "inputTokens": self.input,
            "cachedInputTokens": self.input.min(self.cached),
            "outputTokens": self.output,
            "reasoningTokens": self.output.min(self.reasoning),
            "hasSubagents": self.has_subagents,
        });
        if let Some(creation) = self.cache_creation {
            usage["cacheCreationTokens"] = json!(self.input.min(creation));
        }
        if let Some(model) = model {
            usage["models"] = json!([model]);
        }
        usage
    }
}

/// A Codex request waiting for the user.
struct Pending {
    /// The JSON-RPC id to answer.
    rpc_id: Value,
    reply: Reply,
}

/// How to answer a pending request.
enum Reply {
    /// `{decision}`; `allows` is the kind an accept-for-session allows for
    /// the native thread.
    Decision {
        allows: &'static str,
        thread: String,
    },
    /// The legacy `{decision}` review decisions.
    Legacy {
        allows: &'static str,
        thread: String,
    },
    Permissions {
        permissions: Value,
    },
    Elicitation {
        payload: Value,
    },
    UserInput {
        native_ids: HashMap<String, String>,
    },
}

/// The reference's codexRuntimeModeTurnDefaults: approval policy, reviewer
/// and sandbox for a runtime mode.
fn runtime_mode_policy(mode: &str) -> (Value, &'static str, Value) {
    match mode {
        "approval-required" => (json!("untrusted"), "user", json!({"type": "readOnly"})),
        "auto-accept-edits" => (
            json!("on-request"),
            "user",
            json!({"type": "workspaceWrite"}),
        ),
        "auto" => (
            json!("on-request"),
            "auto_review",
            json!({"type": "workspaceWrite"}),
        ),
        // `never` also rejects browser and app access prompts before the
        // client sees them.
        _ => (
            json!({"granular": {"mcp_elicitations": true, "request_permissions": false,
                "rules": false, "sandbox_approval": false, "skill_approval": false}}),
            "user",
            json!({"type": "dangerFullAccess"}),
        ),
    }
}

/// Why a request got no reply.
enum Failed {
    /// The CLI answered with a JSON-RPC error.
    Rpc(Value),
    /// The CLI exited or closed its output.
    Closed,
    /// The turn was cancelled first.
    Cancelled,
}

impl Session {
    async fn turn(&mut self, spec: &TurnSpec, provider: &ProviderTurn) -> TurnEnd {
        let end = self.drive_turn(spec, provider).await;
        // A retry still running ends with its turn; a failed turn's end
        // fails it with the turn's failure, which it then shows.
        if let Some(retry) = self.retry.take() {
            let status = match end.status {
                TurnStatus::Completed => Some("completed"),
                TurnStatus::Interrupted => Some("interrupted"),
                _ => None,
            };
            if let Some(status) = status {
                self.sink.send(ProviderEvent::TurnItem {
                    item: retry.item(status),
                });
            }
        }
        // A turn Codex started and ended reports what it used, as the
        // reference does; one whose app-server closed never ends there.
        let crashed = end
            .failure
            .as_ref()
            .is_some_and(|failure| crate::workspace::provider::stream_closed(&failure.message));
        if self.turn_id.is_some() && !crashed {
            let completed = end.status == TurnStatus::Completed;
            self.sink.send(ProviderEvent::TurnUsage {
                usage: self
                    .turn_usage
                    .complete(completed, self.reported_model.as_deref()),
            });
        }
        end
    }

    async fn drive_turn(&mut self, spec: &TurnSpec, provider: &ProviderTurn) -> TurnEnd {
        match self.drive(spec, provider).await {
            Ok(end) => end,
            Err(Failed::Cancelled) => TurnEnd::interrupted(true),
            Err(Failed::Closed) => {
                let status = self.cli.exit_status().await;
                TurnEnd::failed(codex_crashed(status), ThreadDisposition::Reusable)
            }
            Err(Failed::Rpc(error)) => TurnEnd::failed(
                ProviderFailure::new(
                    "provider_error",
                    error["message"]
                        .as_str()
                        .unwrap_or("Codex rejected the request."),
                ),
                ThreadDisposition::Reusable,
            ),
        }
    }

    async fn drive(&mut self, spec: &TurnSpec, provider: &ProviderTurn) -> Result<TurnEnd, Failed> {
        // The shared app-server is initialized once.
        let server = self.cli.server.clone();
        let mut initialized = server.initialized.lock().await;
        if initialized.is_none() {
            *initialized = Some(self.initialize().await?);
        }
        let refresh = initialized.unwrap_or(false);
        drop(initialized);
        if let Some(registry) = self
            .gateway
            .commands
            .clone()
            .filter(|r| r.has_commands(provider))
        {
            // A command and a URL merged by Codex under the same name break
            // startup. Managed installations may allowlist commands by name
            // and arguments, so keep direct stdio unless both probes succeed.
            let config = tokio::time::timeout(Duration::from_secs(5), async {
                let policy = self.request("configRequirements/read", Value::Null).await?;
                if policy.get("requirements") != Some(&Value::Null) {
                    return Ok(None);
                }
                let result = self
                    .request(
                        "config/read",
                        json!({
                            "cwd": spec.cwd, "includeLayers": false,
                        }),
                    )
                    .await?;
                Ok(result.get("config").filter(|c| c.is_object()).cloned())
            })
            .await;
            match config {
                Ok(Ok(Some(config))) => {
                    let mut routed = provider.clone();
                    registry.relay_commands(spec, &mut routed, |name| {
                        config["mcp_servers"].get(name).is_none()
                    });
                    return self.open_thread(spec, &routed, refresh).await;
                }
                Ok(Err(error @ (Failed::Cancelled | Failed::Closed))) => return Err(error),
                _ => registry.clear_commands(provider),
            }
        }
        self.open_thread(spec, provider, refresh).await
    }

    async fn initialize(&mut self) -> Result<bool, Failed> {
        let reply = self.request("initialize", initialize_params()).await?;
        self.notify("initialized").await?;
        Ok(supports_mcp_refresh(&reply))
    }

    async fn open_thread(
        &mut self,
        spec: &TurnSpec,
        provider: &ProviderTurn,
        refresh: bool,
    ) -> Result<TurnEnd, Failed> {
        let model = (!provider.model.trim().is_empty()).then(|| provider.model.clone());
        let thread_params = thread_params(spec, provider, refresh);
        let mut resumed = false;
        let mut thread = None;
        // The prompt the turn sends: a thread Codex no longer has starts over
        // with the thread's recovered context ahead of it, as the reference's
        // resumeThread fails into its resume fallback.
        let mut prompt = spec.prompt.as_str();
        // Whether the turn takes the resume fallback's history (a fresh
        // thread), not the resumed thread's handoffs.
        let mut recovered = false;
        // A fork starts a fresh thread with its source's history: this
        // server does not fork Codex threads natively (`thread/fork`) yet.
        if provider.fork_session.is_some() && provider.resume.is_none() {
            if let Some(recovery) = provider.recovery_prompt.as_deref() {
                prompt = recovery;
                recovered = true;
            }
        }
        // What the thread was loaded with: a thread still loaded with the
        // same model and runtime policy is not resumed again. A changed MCP
        // route also needs Codex to load the thread's new config.
        let load_key = json!({
            "model": model, "effort": provider.reasoning_effort, "runtimeMode": self.runtime_mode,
            "interactionMode": provider.interaction_mode(), "cwd": spec.cwd,
            "mcp": codex_mcp_load_key(provider),
        })
        .to_string();
        if let Some(loaded) = provider
            .resume
            .as_deref()
            .filter(|id| !id.is_empty() && self.cli.server.holds(id, &load_key))
        {
            if let Some(carried) = self.cli.bind(loaded) {
                self.subagents = carried;
            }
            resumed = true;
            thread = Some(json!({"thread": {"id": loaded}}));
        } else if let Some(resume) = provider.resume.as_deref().filter(|id| !id.is_empty()) {
            let mut params = thread_params.clone();
            params["threadId"] = json!(resume);
            // The reference resumes without replaying the thread's turns, carrying
            // `codexLoadPermissions` only on restart continuations so an active goal
            // cannot exceed the run's permissions before the turn starts.
            params["excludeTurns"] = json!(true);
            if provider.restart_continuation {
                let (approval_policy, reviewer, sandbox_policy) =
                    runtime_mode_policy(&self.runtime_mode);
                params["approvalsReviewer"] = json!(reviewer);
                params["approvalPolicy"] = approval_policy;
                params["sandbox"] = json!(if sandbox_policy["type"] == "dangerFullAccess" {
                    "danger-full-access"
                } else {
                    "read-only"
                });
            }
            match self.request("thread/resume", params).await {
                Ok(reply) => {
                    resumed = true;
                    if reply["thread"]["id"].as_str() == Some(resume) {
                        if let Some(reported) = reply["model"]
                            .as_str()
                            .map(str::trim)
                            .filter(|model| !model.is_empty())
                        {
                            self.reported_model = Some(reported.to_owned());
                        }
                    }
                    thread = Some(reply);
                }
                // A thread Codex no longer has starts over, as the reference does.
                Err(Failed::Rpc(error)) if thread_not_found(&error) => {
                    if let Some(recovery) = provider.recovery_prompt.as_deref() {
                        prompt = recovery;
                        recovered = true;
                    }
                }
                Err(other) => return Err(other),
            }
        }
        let thread = match thread {
            Some(thread) => thread,
            None => {
                // Codex tags a delegated child's MCP calls with thread_source
                // "subagent", and user threads with "user" (`isDelegatedTaskThread`).
                let mut params = thread_params;
                params["threadSource"] =
                    if provider.app_thread_id.starts_with("thread:delegated-task:") {
                        json!("subagent")
                    } else {
                        json!("user")
                    };
                self.request("thread/start", params).await?
            }
        };
        let Some(thread_id) = thread["thread"]["id"].as_str().map(str::to_owned) else {
            return Ok(TurnEnd::failed(
                ProviderFailure::new("provider_error", "Codex started a thread without an id."),
                ThreadDisposition::Broken,
            ));
        };
        self.thread_id = Some(thread_id.clone());
        if let Some(carried) = self.cli.bind(&thread_id) {
            self.subagents = carried;
        }
        self.cli.server.mark_loaded(&thread_id, Some(load_key));
        self.sink.send(ProviderEvent::ProviderThread {
            driver: CODEX.into(),
            native_thread_id: thread_id.clone(),
            resumed,
            model: thread["model"]
                .as_str()
                .map(str::to_owned)
                .or(model.clone()),
            opencode2: None,
            native_title: None,
            native_updated_at: None,
            context_usage: None,
            session_started: None,
        });
        // The context handoff's history goes to the thread as native items
        // before the prompt (the reference's injectHistory); a Codex that
        // does not know `thread/inject_items` takes it inline instead.
        let items = if recovered {
            provider.recovery_inject_items.as_ref()
        } else {
            provider.inject_items.as_ref()
        };
        if let Some(items) = items.filter(|items| items.as_array().is_some_and(|i| !i.is_empty())) {
            let params = json!({"threadId": thread_id, "items": items});
            match self.request("thread/inject_items", params).await {
                Ok(_) => {
                    self.history_injected = true;
                    if let Some(plain) = provider.injected_prompt.as_deref() {
                        prompt = plain;
                    }
                }
                Err(Failed::Rpc(error)) if error["code"] == -32601 => {}
                Err(other) => return Err(other),
            }
        }

        let (approval_policy, reviewer, sandbox_policy) = runtime_mode_policy(&self.runtime_mode);
        // `toCodexInput`: the text naming each attachment's file, then each
        // supported image as a data URL.
        let mut input = vec![json!({"type": "text", "text": prompt})];
        if !provider.attachments.is_empty() {
            use crate::workspace::attachment_prompt;
            let text = attachment_prompt::text_with_paths(prompt, &provider.attachments);
            input.clear();
            if !text.is_empty() {
                input.push(json!({"type": "text", "text": text}));
            }
            let mut audio_bytes = 0u64;
            for attachment in &provider.attachments {
                if !attachment_prompt::is_native_image(attachment) {
                    if provider.supports_audio_input {
                        if let Some(size) = super::codex_audio::audio_size(attachment) {
                            audio_bytes = audio_bytes.saturating_add(size);
                            input.push(json!({"type":"localAudio", "path":attachment["path"]}));
                        }
                    }
                    continue;
                }
                match attachment_prompt::image_base64(attachment) {
                    Ok(data) => input.push(json!({
                        "type": "image",
                        "url": format!("data:{};base64,{data}", attachment["mimeType"].as_str().unwrap_or_default()),
                    })),
                    Err(message) => {
                        return Ok(TurnEnd::failed(
                            ProviderFailure::new("provider_error", message),
                            ThreadDisposition::Reusable,
                        ))
                    }
                }
            }
            if audio_bytes > super::codex_audio::BUDGET {
                input.retain(|item| item["type"] != "localAudio");
            }
        }
        let mut turn_params = json!({
            "threadId": thread_id,
            "input": input,
            "cwd": spec.cwd,
            "approvalsReviewer": reviewer,
            "approvalPolicy": approval_policy,
            "sandboxPolicy": sandbox_policy,
            "summary": "auto",
        });
        if let Some(model) = &model {
            turn_params["model"] = json!(model);
        }
        if let Some(effort) = &provider.reasoning_effort {
            turn_params["effort"] = json!(effort);
        }
        // Codex supplies its own mode instructions; both modes go, so
        // leaving Plan clears it.
        let mut settings = json!({"model": provider.model});
        if let Some(effort) = &provider.reasoning_effort {
            settings["reasoning_effort"] = json!(effort);
        }
        turn_params["collaborationMode"] =
            json!({"mode": provider.interaction_mode(), "settings": settings});
        // T3's instructions for the agent, as the reference's turns carry
        // them (`buildCodexAdditionalContext`).
        if let Some(mcp) = &provider.mcp {
            turn_params["additionalContext"] = crate::agent_instructions::codex_additional_context(
                &provider.model,
                provider.reasoning_effort.as_deref(),
                mcp.device_tools,
                &provider.agent_feedback,
            );
        }
        if let Some(trigger) = &provider.turn_trigger {
            turn_params["turnTrigger"] = json!(trigger);
        }
        let started = self.request("turn/start", turn_params).await?;
        if let Some(id) = started["turn"]["id"].as_str() {
            self.turn_started(id);
        }

        // Wait for the turn to end; a cancel interrupts it.
        let mut interrupt_deadline = None;
        while self.terminal.is_none() {
            // A retry that outlasts its budget fails the turn, unless the
            // turn is already being stopped.
            let retry_deadline = self
                .retry
                .as_ref()
                .filter(|_| !self.cancelled && self.stalled.is_none())
                .map(|retry| retry.deadline);
            let line = tokio::select! {
                line = self.cli.next_line() => line,
                _ = cancelled(&mut self.cancel), if !self.cancelled => {
                    self.cancelled = true;
                    self.interrupt().await;
                    interrupt_deadline = Some(tokio::time::Instant::now() + INTERRUPT_GRACE);
                    continue;
                }
                _ = sleep_until(interrupt_deadline) => {
                    if let Some(failure) = self.stalled.take() {
                        return Ok(TurnEnd::failed(failure, ThreadDisposition::Reusable));
                    }
                    return Ok(TurnEnd::interrupted(true));
                }
                _ = sleep_until(retry_deadline) => {
                    self.fail_stalled_retry();
                    self.interrupt().await;
                    interrupt_deadline = Some(tokio::time::Instant::now() + INTERRUPT_GRACE);
                    continue;
                }
                response = next_response(&mut self.responses) => {
                    self.respond(response).await;
                    continue;
                }
            };
            let Some(line) = line else {
                if let Some(failure) = self.stalled.take() {
                    return Ok(TurnEnd::failed(failure, ThreadDisposition::Reusable));
                }
                if self.cancelled {
                    return Ok(TurnEnd::interrupted(true));
                }
                return Err(Failed::Closed);
            };
            self.handle_line(&line).await;
        }
        let end = self.end().await;
        if end.status == TurnStatus::Completed && !self.cancelled {
            if let (Some(route), Some(thread), Some(turn)) = (
                super::Suggestion::for_turn(spec),
                &self.thread_id,
                &self.turn_id,
            ) {
                // Older Codex versions do not support sampling. A failed sample must never fail a turn.
                let params = json!({"threadId":thread, "expectedTurnId":turn, "effort":"low",
                    "prompt":"Predict the next message the user will send in this conversation. Reply with only that message, written as the user would type it, in under 20 words. Do not use tools. If there is no clear next step, reply with nothing."});
                if let Ok(Ok(response)) = tokio::time::timeout(
                    Duration::from_secs(3),
                    self.request("thread/sample", params),
                )
                .await
                {
                    if let Some(event) = route.event(&response["text"]) {
                        self.sink.send(event);
                    }
                }
            }
        }
        Ok(end)
    }

    /// The reference's failStalledProviderRetry: a retry that outlasted its
    /// budget fails the turn with the retry's failure, no longer retryable
    /// (a usage limit when its last attempt got a 429), unless Codex
    /// reported a failure of its own first. The turn is then stopped.
    fn fail_stalled_retry(&mut self) {
        let Some(retry) = &self.retry else { return };
        let mut failure = retry.notice.failure.clone();
        failure.retryable = Some(false);
        if http_status(&retry.notice.error_info) == Some(429) {
            failure.class = "usage_limit".into();
        }
        let failure = match &self.last_error {
            Some(notice) => notice.failure.clone(),
            None => failure,
        };
        self.stalled = Some(failure);
    }

    async fn end(&mut self) -> TurnEnd {
        let turn = self.terminal.take().unwrap_or_default();
        if let Some(mut failure) = self.stalled.take() {
            if failure.class == "usage_limit" {
                failure.reset_at = self.usage_limit_reset().await;
            }
            return TurnEnd::failed(failure, ThreadDisposition::Reusable);
        }
        match turn["status"].as_str() {
            Some("completed") => TurnEnd::completed(),
            Some("interrupted") => TurnEnd::interrupted(self.cancelled),
            _ => {
                let mut failure = self.turn_failure(&turn["error"]);
                if failure.class == "usage_limit" {
                    failure.reset_at = self.usage_limit_reset().await;
                }
                TurnEnd::failed(failure, ThreadDisposition::Reusable)
            }
        }
    }

    /// The failure of a turn that ended with `error`, as the reference's
    /// makeRootTerminalEvent finds it: what an `error` notification (or the
    /// retry still running) said, when the turn's own error repeats it,
    /// else the turn's error.
    fn turn_failure(&self, error: &Value) -> ProviderFailure {
        let message = error["message"].as_str();
        let info = &error["codexErrorInfo"];
        let code = error_code(info);
        let class = failure_class(info, code.as_deref());
        let retry = self.retry.as_ref();
        let previous = self
            .last_error
            .as_ref()
            .or(retry.map(|retry| &retry.notice));
        // Retry exhaustion without a status cannot replace the notice's evidence.
        let has_class = code
            .as_deref()
            .is_some_and(|code| !needs_evidence(info, code));
        let mut failure = match previous {
            Some(previous)
                if message.is_none_or(|message| message == previous.native_message)
                    && (code.is_none() || code == previous.native_code)
                    && (!has_class || previous.failure.class == class) =>
            {
                previous.failure.clone()
            }
            _ => {
                let mut failure =
                    ProviderFailure::new(class, message.unwrap_or("Provider turn failed."));
                failure.code = code.clone();
                failure
            }
        };
        // Codex reports an exhausted stream error as `other` with the same details.
        let notification = self.last_error.as_ref();
        if failure.class == "provider_error"
            && failure
                .code
                .as_deref()
                .is_some_and(|code| needs_evidence(info, code))
            && notification.is_none_or(|notice| {
                notice.failure.class == "transport_error"
                    || notice
                        .native_code
                        .as_deref()
                        .is_some_and(|code| needs_evidence(&notice.error_info, code))
            })
            && (retry.is_some_and(|retry| {
                message == Some(retry.native_details.as_str())
                    && failure_class(
                        &retry.notice.error_info,
                        retry.notice.native_code.as_deref(),
                    ) == "transport_error"
            }) || notification.is_some_and(|notice| {
                notice.failure.class == "transport_error"
                    && message == Some(notice.native_message.as_str())
            }))
        {
            failure.class = "transport_error".into();
        }
        failure
    }

    /// Codex's `error` notification: one it will not retry is the failure
    /// its turn ends with; one it retries shows as a provider retry item
    /// until the turn makes progress or ends.
    fn error_notice(&mut self, params: &Value) {
        // A turn already failing for its stalled retry ignores later notices.
        if self.stalled.is_some() {
            return;
        }
        let error = &params["error"];
        let native_message = error["message"].as_str().unwrap_or_default().to_owned();
        let info = error["codexErrorInfo"].clone();
        let code = error_code(&info);
        let details = error["additionalDetails"]
            .as_str()
            .map(str::trim)
            .filter(|details| !details.is_empty());
        if params["willRetry"] != true {
            let mut failure = ProviderFailure::new(
                failure_class(&info, code.as_deref()),
                details.unwrap_or(&native_message),
            );
            failure.code = code.clone();
            self.last_error = Some(Notice {
                native_message,
                native_code: code,
                error_info: info,
                failure,
            });
            return;
        }
        let class = if usage_limit_error(code.as_deref(), &info) {
            "usage_limit"
        } else if code
            .as_deref()
            .is_some_and(|code| code.starts_with("http") || code.starts_with("responseStream"))
        {
            "transport_error"
        } else {
            "provider_error"
        };
        let mut failure = ProviderFailure::new(class, details.unwrap_or(&native_message));
        failure.code = code.clone();
        failure.retryable = Some(true);
        let previous = self.retry.take();
        let progress = retry_progress(&native_message);
        let retry = ProviderRetry {
            attempt: progress.map_or_else(
                || previous.as_ref().map_or(0, |retry| retry.attempt) + 1,
                |(attempt, _)| attempt,
            ),
            // Codex drops the count once it waits for the network, which has no limit.
            max_attempts: progress.map(|(_, max)| max),
            native_details: match details {
                Some(_) => error["additionalDetails"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                None => native_message.clone(),
            },
            notice: Notice {
                native_message,
                native_code: code,
                error_info: info,
                failure,
            },
            item_id: previous.as_ref().map_or_else(
                || match self.recovered_retries {
                    0 => PROVIDER_RETRY_ITEM.to_owned(),
                    n => format!("{PROVIDER_RETRY_ITEM}:{n}"),
                },
                |retry| retry.item_id.clone(),
            ),
            deadline: previous.as_ref().map_or_else(
                || tokio::time::Instant::now() + self.retry_budget,
                |retry| retry.deadline,
            ),
        };
        self.sink.send(ProviderEvent::TurnItem {
            item: retry.item("running"),
        });
        self.retry = Some(retry);
    }

    /// New model output proves Codex recovered from its retry
    /// (`completeProviderRetry`).
    fn complete_retry(&mut self) {
        if self.stalled.is_some() {
            return;
        }
        if let Some(retry) = self.retry.take() {
            self.recovered_retries += 1;
            self.sink.send(ProviderEvent::TurnItem {
                item: retry.item("completed"),
            });
        }
    }

    /// When the usage limit a turn hit resets, as the reference finds it:
    /// from the rate limits Codex reported, else by asking Codex
    /// (`account/rateLimits/read`, ten seconds at most).
    async fn usage_limit_reset(&mut self) -> Option<String> {
        if let Some(reset) = self.rate_limits.as_ref().and_then(usage_limit_reset_at) {
            return Some(reset);
        }
        let read = tokio::time::timeout(
            Duration::from_secs(10),
            self.request("account/rateLimits/read", Value::Null),
        )
        .await
        .ok()?
        .ok()?;
        let limits = if read["rateLimitsByLimitId"]["codex"].is_object() {
            &read["rateLimitsByLimitId"]["codex"]
        } else {
            &read["rateLimits"]
        };
        usage_limit_reset_at(limits)
    }

    fn turn_started(&mut self, id: &str) {
        if self.turn_id.is_none() {
            self.turn_id = Some(id.to_owned());
            self.turn_usage = TurnUsage::new();
            self.sink.send(ProviderEvent::ProviderTurn {
                native_turn_id: Some(id.to_owned()),
                native_turn_ref: None,
                conversation_head: None,
                status: TurnStatus::Running,
                model: self.reported_model.clone(),
                session: None,
                history_injected: self.history_injected,
            });
        }
    }

    /// `turn/steer`: `text` joins the running turn as the user's input.
    /// Registered as pending until Codex echoes `clientUserMessageId` on a
    /// `userMessage` item (or rejects the steer RPC).
    async fn steer(&mut self, message_id: &str, text: &str) {
        let (Some(thread_id), Some(turn_id)) = (self.thread_id.clone(), self.turn_id.clone())
        else {
            return;
        };
        let id = self.cli.next_id();
        self.pending_steers.insert(message_id.to_owned(), id);
        self.sink.send(ProviderEvent::SteerUpdated {
            message_id: message_id.to_owned(),
            status: "pending".into(),
            untaken: false,
            unread_notice_after: None,
        });
        let written = self
            .cli
            .write(&json!({"id": id, "method": "turn/steer", "params": {
                "clientUserMessageId": message_id,
                "expectedTurnId": turn_id,
                "input": [{"type": "text", "text": text}],
                "threadId": thread_id,
            }}))
            .await
            .is_ok();
        if !written && self.pending_steers.remove(message_id).is_some() {
            self.sink.send(ProviderEvent::SteerUpdated {
                message_id: message_id.to_owned(),
                status: "completed".into(),
                untaken: true,
                unread_notice_after: None,
            });
        }
    }

    async fn interrupt(&mut self) {
        let (Some(thread_id), Some(turn_id)) = (self.thread_id.clone(), self.turn_id.clone())
        else {
            return;
        };
        let id = self.cli.next_id();
        // The reply does not matter; `turn/completed` reports the outcome.
        let _ = self
            .cli
            .write(&json!({"id": id, "method": "turn/interrupt",
                "params": {"threadId": thread_id, "turnId": turn_id}}))
            .await;
    }

    /// Asks Codex to stop a child's turn (written by the loop reading the children); its
    /// answer does not matter.
    fn interrupt_child(&mut self, child: &str, turn: &str) {
        self.child_interrupts
            .push((child.to_owned(), turn.to_owned()));
    }

    /// Reads what Codex reports of the turn's subagents after the turn ended, until none runs
    /// or `limit` passes.
    async fn follow_children(&mut self, limit: Duration) {
        let deadline = tokio::time::Instant::now() + limit;
        while !self.subagents.running().is_empty() {
            let Ok(Some(line)) = tokio::time::timeout_at(deadline, self.cli.next_line()).await
            else {
                return;
            };
            if let Ok(message) = serde_json::from_str::<Value>(&line) {
                let child = message["params"]["threadId"]
                    .as_str()
                    .filter(|thread| self.subagents.follows(thread))
                    .map(str::to_owned);
                if let (Some(child), Some(method)) = (child, message["method"].as_str()) {
                    let params = message["params"].clone();
                    // The parent's subagent already ended with its turn; the child's own
                    // records still come.
                    let parent = self.handle_child(&child, method, &params);
                    drop(parent);
                    for (child, turn) in std::mem::take(&mut self.child_interrupts) {
                        let id = self.cli.next_id();
                        let _ = self
                            .cli
                            .write(&json!({"id": id, "method": "turn/interrupt",
                                "params": {"threadId": child, "turnId": turn}}))
                            .await;
                    }
                }
            }
        }
    }

    /// A subagent's own turn, as the reference's adapter follows it on the child's thread:
    /// its start and end (a `subagent_turn` item) and its items, each tagged with the child's
    /// native thread so they go to the child thread, not the parent's.
    fn handle_child(&mut self, child: &str, method: &str, params: &Value) -> Vec<ProviderItem> {
        let mut parent = Vec::new();
        match method {
            "turn/started" | "turn/completed" => {
                let turn = &params["turn"];
                let Some(turn_id) = turn["id"].as_str() else {
                    return parent;
                };
                let started = method == "turn/started";
                // A child turn that starts after its parent was stopped is stopped at once,
                // and nothing of it is recorded (`emitSubagentProviderTurnStarted`).
                if started && self.stopped {
                    self.stopped_child_turns.insert(turn_id.to_owned());
                    self.interrupt_child(child, turn_id);
                    return parent;
                }
                if self.stopped_child_turns.remove(turn_id) {
                    self.subagents.child_turn_ended(child, "interrupted");
                    return parent;
                }
                let (marker, changed) = child_turn(&mut self.subagents, child, started, turn);
                self.sink.send(ProviderEvent::TurnItem { item: marker });
                parent.extend(changed);
            }
            "item/started" | "item/completed" => {
                let turn = params["turnId"].as_str().unwrap_or_default();
                if self.stopped_child_turns.contains(turn) {
                    return parent;
                }
                let (item, changed) = child_item(
                    &mut self.subagents,
                    child,
                    method == "item/completed",
                    params,
                );
                if let Some(item) = item {
                    self.sink.send(ProviderEvent::TurnItem { item });
                }
                parent.extend(changed);
            }
            _ => {}
        }
        parent
    }

    /// Asks Codex for a child's model without waiting on it: `thread/read`, or once that names
    /// none, `thread/resume` (`registerSubagentThread`).
    async fn read_child(&mut self, native: String, resume: bool) {
        let id = self.cli.next_id();
        let (method, params) = if resume {
            (
                "thread/resume",
                json!({"threadId": native, "excludeTurns": true}),
            )
        } else {
            (
                "thread/read",
                json!({"threadId": native, "includeTurns": false}),
            )
        };
        if self
            .cli
            .write(&json!({"id": id, "method": method, "params": params}))
            .await
            .is_ok()
        {
            self.child_reads.insert(id, (native, resume));
        }
    }

    /// What Codex answered about a child's model.
    async fn child_selection(&mut self, native: String, resumed: bool, result: &Value) {
        let thread = &result["thread"];
        let (model, effort) = if resumed {
            (&result["model"], &result["reasoningEffort"])
        } else {
            (&thread["model"], &thread["reasoningEffort"])
        };
        match model.as_str().filter(|m| !m.trim().is_empty()) {
            Some(model) if thread["id"] == native.as_str() => {
                if let Some(item) = self.subagents.selected(&native, model, effort.as_str()) {
                    self.sink.send(ProviderEvent::TurnItem { item });
                }
            }
            _ if !resumed => self.read_child(native, true).await,
            _ => {}
        }
    }

    async fn notify(&mut self, method: &str) -> Result<(), Failed> {
        self.cli
            .write(&json!({"method": method}))
            .await
            .map_err(|_| Failed::Closed)
    }

    /// Send a request and read until its reply, handling what arrives
    /// before it.
    async fn request(&mut self, method: &str, params: Value) -> Result<Value, Failed> {
        let id = self.cli.next_id();
        self.cli
            .write(&json!({"id": id, "method": method, "params": params}))
            .await
            .map_err(|_| Failed::Closed)?;
        loop {
            let line = tokio::select! {
                line = self.cli.next_line() => line,
                _ = cancelled(&mut self.cancel), if !self.cancelled => {
                    self.cancelled = true;
                    return Err(Failed::Cancelled);
                }
                response = next_response(&mut self.responses) => {
                    self.respond(response).await;
                    continue;
                }
            };
            let Some(line) = line else {
                return Err(Failed::Closed);
            };
            let Ok(message) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if message.get("method").is_none() && message["id"].as_u64() == Some(id) {
                return match message.get("error") {
                    Some(error) => Err(Failed::Rpc(error.clone())),
                    None => Ok(message["result"].clone()),
                };
            }
            self.handle(message).await;
        }
    }

    async fn handle_line(&mut self, line: &str) {
        if let Ok(message) = serde_json::from_str::<Value>(line) {
            self.handle(message).await;
        }
    }

    async fn handle(&mut self, message: Value) {
        let Some(method) = message["method"].as_str() else {
            // A child's model, which nothing waits for, or a rejected turn/steer.
            if let Some(id) = message["id"].as_u64() {
                if let Some((native, resumed)) = self.child_reads.remove(&id) {
                    self.child_selection(native, resumed, &message["result"])
                        .await;
                } else if message.get("error").is_some() {
                    if let Some(message_id) = self
                        .pending_steers
                        .iter()
                        .find_map(|(msg_id, rpc_id)| (*rpc_id == id).then(|| msg_id.clone()))
                    {
                        self.pending_steers.remove(&message_id);
                        self.sink.send(ProviderEvent::SteerUpdated {
                            message_id,
                            status: "completed".into(),
                            untaken: true,
                            unread_notice_after: None,
                        });
                    }
                }
            }
            return; // A reply to a request nobody waits for.
        };
        let params = &message["params"];
        if let Some(id) = message.get("id").filter(|id| !id.is_null()) {
            if let Some(reply) = self.server_request(id, method, params) {
                let response = match reply {
                    Ok(result) => json!({"id": id, "result": result}),
                    Err(error) => json!({"id": id, "error": error}),
                };
                let _ = self.cli.write(&response).await;
            }
            return;
        }
        // What Codex sends about a subagent's own thread is the child's.
        if let Some(child) = params["threadId"]
            .as_str()
            .filter(|thread| self.subagents.follows(thread))
        {
            let child = child.to_owned();
            for item in self.handle_child(&child, method, params) {
                self.sink.send(ProviderEvent::TurnItem { item });
            }
            return;
        }
        // Only our turn's notifications; the app-server runs only our thread,
        // but a resumed thread can replay others.
        if let Some(turn) = params["turnId"].as_str().or(params["turn"]["id"].as_str()) {
            if self.turn_id.as_deref().is_some_and(|ours| ours != turn) && method != "turn/started"
            {
                return;
            }
        }
        match method {
            "thread/settings/updated" => {
                if let Some(reported) = params["threadSettings"]["model"]
                    .as_str()
                    .map(str::trim)
                    .filter(|model| !model.is_empty())
                {
                    self.reported_model = Some(reported.to_owned());
                }
            }
            "model/rerouted" => {
                if let Some(reported) = params["toModel"]
                    .as_str()
                    .map(str::trim)
                    .filter(|model| !model.is_empty())
                {
                    self.reported_model = Some(reported.to_owned());
                    if let Some(id) = self.turn_id.clone() {
                        self.sink.send(ProviderEvent::ProviderTurn {
                            native_turn_id: Some(id),
                            native_turn_ref: None,
                            conversation_head: None,
                            status: TurnStatus::Running,
                            model: self.reported_model.clone(),
                            session: None,
                            history_injected: self.history_injected,
                        });
                    }
                }
            }
            "turn/started" => {
                if let Some(id) = params["turn"]["id"].as_str() {
                    self.turn_started(id);
                }
            }
            "turn/completed" => {
                let turn = &params["turn"];
                if self.turn_id.is_none() || turn["id"].as_str() == self.turn_id.as_deref() {
                    self.terminal = Some(turn.clone());
                }
            }
            "item/started" | "item/completed" => {
                let native = &params["item"];
                if native["type"] == "userMessage" {
                    if let Some(client_id) = native["clientId"].as_str() {
                        if self.pending_steers.remove(client_id).is_some() {
                            self.sink.send(ProviderEvent::SteerUpdated {
                                message_id: client_id.to_owned(),
                                status: "completed".into(),
                                untaken: false,
                                unread_notice_after: None,
                            });
                        }
                    }
                }
                // Only new model output proves recovery; an item's end can
                // arrive while Codex still retries.
                if method == "item/started"
                    && !matches!(
                        native["type"].as_str(),
                        Some("contextCompaction" | "userMessage" | "subAgentActivity")
                    )
                {
                    self.complete_retry();
                }
                if let (Some("fileChange"), Some(id)) =
                    (native["type"].as_str(), native["id"].as_str())
                {
                    if method == "item/started" {
                        let changes: serde_json::Map<String, Value> = native["changes"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|change| {
                                Some((change["path"].as_str()?.to_owned(), change["kind"].clone()))
                            })
                            .collect();
                        self.file_changes
                            .insert(id.to_owned(), Value::Object(changes));
                    } else {
                        self.file_changes.remove(id);
                    }
                }
                // A native subagent's spawn and the calls that follow it show as
                // its subagent item.
                if native["type"] == "subAgentActivity" {
                    if native["kind"] == "started" {
                        self.turn_usage.has_subagents = true;
                    }
                    let (item, read) = self.subagents.activity(native);
                    if let Some(item) = item {
                        self.sink.send(ProviderEvent::TurnItem { item });
                    }
                    if let Some(child) = read {
                        self.read_child(child, false).await;
                    }
                } else if native["type"] == "collabAgentToolCall" {
                    if native["tool"] == "spawnAgent" {
                        self.turn_usage.has_subagents = true;
                    }
                    for item in self.subagents.observe(native) {
                        self.sink.send(ProviderEvent::TurnItem { item });
                    }
                } else if let Some(item) = map_item(&params["item"], method == "item/completed") {
                    self.sink.send(ProviderEvent::TurnItem { item });
                }
            }
            "item/agentMessage/delta"
            | "item/reasoning/summaryTextDelta"
            | "item/reasoning/textDelta"
            | "item/plan/delta" => {
                if let (Some(item_id), Some(delta)) =
                    (params["itemId"].as_str(), params["delta"].as_str())
                {
                    // An empty reasoning delta is no progress.
                    if method == "item/agentMessage/delta"
                        || method == "item/plan/delta"
                        || !delta.is_empty()
                    {
                        self.complete_retry();
                    }
                    self.sink.send(ProviderEvent::TurnItemDelta {
                        held: false,
                        item_id: item_id.into(),
                        delta: delta.into(),
                    });
                }
            }
            "item/commandExecution/outputDelta" => {
                if let (Some(item_id), Some(chunk)) =
                    (params["itemId"].as_str(), params["delta"].as_str())
                {
                    self.sink.send(ProviderEvent::CommandOutputDelta {
                        item_id: item_id.into(),
                        chunk: chunk.into(),
                    });
                }
            }
            "turn/plan/updated" => {
                self.complete_retry();
                let steps = params["plan"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|step| {
                        Some(PlanStep {
                            step: step["step"].as_str()?.into(),
                            status: step["status"].as_str().unwrap_or("pending").into(),
                        })
                    })
                    .collect();
                self.sink.send(ProviderEvent::Plan {
                    steps,
                    explanation: params["explanation"].as_str().map(str::to_owned),
                });
            }
            // A resumed thread first repeats its last turn's usage, which
            // only sets the baseline the turn's usage counts from.
            "thread/tokenUsage/updated" if self.turn_id.is_none() => {
                self.usage_baseline = Some(Breakdown::of(&params["tokenUsage"]["total"]));
            }
            "thread/tokenUsage/updated" => {
                let usage = &params["tokenUsage"];
                let total = Breakdown::of(&usage["total"]);
                self.turn_usage
                    .add(self.usage_baseline, total, Breakdown::of(&usage["last"]));
                self.usage_baseline = Some(total);
                let last = &usage["last"];
                let count = |key: &str| last[key].as_i64().unwrap_or(0).max(0) as u64;
                self.sink.send(ProviderEvent::Usage {
                    usage: TokenUsage {
                        used_tokens: count("totalTokens"),
                        max_tokens: usage["modelContextWindow"].as_u64(),
                        input_tokens: count("inputTokens"),
                        cached_input_tokens: count("cachedInputTokens"),
                        output_tokens: count("outputTokens"),
                        reasoning_output_tokens: count("reasoningOutputTokens"),
                        ..TokenUsage::default()
                    },
                });
            }
            "account/rateLimits/updated" => {
                // The newest snapshot of each window wins.
                let mut merged = self.rate_limits.take().unwrap_or_else(|| json!({}));
                for (key, value) in params["rateLimits"].as_object().into_iter().flatten() {
                    if !value.is_null() {
                        merged[key] = value.clone();
                    }
                }
                self.rate_limits = Some(merged);
            }
            "mcpServer/startupStatus/updated" => self.mcp_startup_status(params),
            "error" => self.error_notice(params),
            _ => {}
        }
    }

    /// Codex's MCP server startup status: a failed server that needs a
    /// sign-in asks the thread for one, and any other failure is shown once
    /// per native thread and server with a message of its own.
    fn mcp_startup_status(&mut self, params: &Value) {
        let Some(native_thread) = params["threadId"].as_str() else {
            return;
        };
        let Some(name) = params["name"].as_str() else {
            return;
        };
        match params["status"].as_str() {
            Some("ready") => {
                self.cli
                    .server
                    .clear_mcp_startup_notice(native_thread, name);
                return;
            }
            Some("failed") => {}
            _ => return,
        }
        let error = params["error"].as_str();
        let sign_in = codex_mcp_startup_needs_sign_in(params)
            || self.gateway.sign_in.required(&self.app_thread_id, name);
        let preview = codex_mcp_startup_notice(
            &format!("mcp-startup-failed:{}:{name}", self.turn_key),
            name,
            error,
            sign_in,
        );
        let message = preview
            .fields
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if !self
            .cli
            .server
            .claim_mcp_startup_notice(native_thread, name, &message)
        {
            return;
        }
        self.sink.send(ProviderEvent::TurnItem { item: preview });
    }

    /// A request from Codex: answered now when the reference answers it
    /// itself, otherwise recorded as a runtime request that waits for the
    /// user (`None`).
    fn server_request(
        &mut self,
        rpc_id: &Value,
        method: &str,
        params: &Value,
    ) -> Option<Result<Value, Value>> {
        let text = |key: &str| params[key].as_str().unwrap_or_default().to_owned();
        let mode = self.runtime_mode.clone();
        let (request, reply) = match method {
            "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
                let command = method == "item/commandExecution/requestApproval";
                let kind = if command { "command" } else { "file-change" };
                let thread = text("threadId");
                // T3's Full access policy is granular, under which Codex still
                // asks before commands it deems dangerous; the reference
                // accepts those itself (#40773). Managed-network asks enforce
                // the user's allowlist, so they still ask.
                if command
                    && mode == "full-access"
                    && params["networkApprovalContext"].is_null()
                    && params["proposedNetworkPolicyAmendments"]
                        .as_array()
                        .is_none_or(Vec::is_empty)
                {
                    return Some(Ok(json!({"decision": "accept"})));
                }
                if requests::session_allows(&thread, &mode, kind) {
                    return Some(Ok(json!({"decision": "acceptForSession"})));
                }
                let item = text("itemId");
                let native = match params["approvalId"].as_str() {
                    Some(approval) if command => approval.to_owned(),
                    _ => item.clone(),
                };
                let prompt = if command {
                    params["reason"]
                        .as_str()
                        .or(params["command"].as_str())
                        .map(str::to_owned)
                } else {
                    requests::file_change_prompt(params, self.file_changes.get(&item))
                };
                let mut request = requests::open(&native, &item, kind, &mode);
                if let Some(prompt) = prompt {
                    request.fields.insert("prompt".into(), json!(prompt));
                }
                (
                    request,
                    Reply::Decision {
                        allows: kind,
                        thread,
                    },
                )
            }
            "item/permissions/requestApproval" => {
                let item = text("itemId");
                let kind = requests::permissions_kind(&params["permissions"]);
                let mut request = requests::open(&item, &item, kind, &mode);
                if let Some(reason) = params["reason"].as_str() {
                    request.fields.insert("prompt".into(), json!(reason));
                }
                (
                    request,
                    Reply::Permissions {
                        permissions: params["permissions"].clone(),
                    },
                )
            }
            "mcpServer/elicitation/request" => {
                let acceptance = requests::elicitation_response(params, "accept");
                if acceptance["action"] != "accept" || mode == "full-access" {
                    return Some(Ok(if acceptance["action"] == "accept" {
                        acceptance
                    } else {
                        json!({"action": "cancel"})
                    }));
                }
                let native = if params["mode"] == "url" {
                    text("elicitationId")
                } else {
                    format!("mcp-elicitation:{}", text("serverName"))
                };
                let (app_name, options) = requests::describe_elicitation(params);
                let mut request = requests::open(&native, &native, "mcp-elicitation", &mode);
                request
                    .fields
                    .insert("prompt".into(), json!(text("message")));
                request.fields.insert("appName".into(), json!(app_name));
                request.fields.insert("options".into(), options);
                (
                    request,
                    Reply::Elicitation {
                        payload: params.clone(),
                    },
                )
            }
            "execCommandApproval" | "applyPatchApproval" => {
                let command = method == "execCommandApproval";
                let kind = if command { "command" } else { "file-change" };
                let thread = text("conversationId");
                if requests::session_allows(&thread, &mode, kind) {
                    return Some(Ok(json!({"decision": "approved_for_session"})));
                }
                let call = text("callId");
                let (native, prompt) = if command {
                    let joined = params["command"]
                        .as_array()
                        .map(|words| {
                            words
                                .iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join(" ")
                        })
                        .unwrap_or_default();
                    (
                        params["approvalId"].as_str().unwrap_or(&call).to_owned(),
                        Some(params["reason"].as_str().map_or(joined, str::to_owned)),
                    )
                } else {
                    (
                        call.clone(),
                        requests::file_change_prompt(params, Some(&params["fileChanges"])),
                    )
                };
                let mut request = requests::open(&native, &call, kind, &mode);
                if let Some(prompt) = prompt {
                    request.fields.insert("prompt".into(), json!(prompt));
                }
                (
                    request,
                    Reply::Legacy {
                        allows: kind,
                        thread,
                    },
                )
            }
            "item/tool/requestUserInput" => {
                let item = text("itemId");
                let (questions, native_ids) = requests::codex_questions(&params["questions"]);
                let mut request = requests::open(&item, &item, "user_input", &mode);
                request.fields.insert("questions".into(), questions);
                (request, Reply::UserInput { native_ids })
            }
            _ => {
                return Some(Err(
                    json!({"code": -32601, "message": format!("Method not found: {method}")}),
                ))
            }
        };
        self.pending.insert(
            request.id.clone(),
            Pending {
                rpc_id: rpc_id.clone(),
                reply,
            },
        );
        self.sink
            .send(ProviderEvent::RuntimeRequestOpened { request });
        None
    }

    /// Answer a pending request with the user's response.
    async fn respond(&mut self, response: RuntimeResponse) {
        if let Some(text) = &response.steer {
            return self.steer(&response.id, text).await;
        }
        let Some(pending) = self.pending.remove(&response.id) else {
            return;
        };
        let decision = requests::decision(&response);
        let session = matches!(decision, "acceptForSession" | "acceptAlways");
        let result = match pending.reply {
            Reply::Decision { allows, thread } => {
                if session {
                    requests::allow_for_session(&thread, &self.runtime_mode, allows);
                }
                let decision = if decision == "acceptAlways" {
                    "acceptForSession"
                } else {
                    decision
                };
                json!({"decision": decision})
            }
            Reply::Legacy { allows, thread } => {
                if session {
                    requests::allow_for_session(&thread, &self.runtime_mode, allows);
                }
                json!({"decision": requests::legacy_decision(decision)})
            }
            Reply::Permissions { permissions } => {
                requests::permissions_response(decision, &permissions)
            }
            Reply::Elicitation { payload } => requests::elicitation_response(&payload, decision),
            Reply::UserInput { native_ids } => {
                let Some(answers) = &response.answers else {
                    // The reference refuses an answer without answers; the
                    // request keeps waiting.
                    self.pending.insert(
                        response.id.clone(),
                        Pending {
                            rpc_id: pending.rpc_id,
                            reply: Reply::UserInput { native_ids },
                        },
                    );
                    return;
                };
                json!({"answers": requests::codex_answers(answers, &native_ids)})
            }
        };
        let _ = self
            .cli
            .write(&json!({"id": pending.rpc_id, "result": result}))
            .await;
    }
}

pub(super) fn thread_not_found(error: &Value) -> bool {
    error["message"].as_str().is_some_and(|message| {
        message.starts_with("thread not found:") || message.contains("no rollout found")
    })
}

/// The reference's codexItemStatus, for turn items.
fn item_status(item: &Value, completed: bool) -> &'static str {
    match item["status"].as_str() {
        Some("inProgress") => "running",
        Some("completed") => "completed",
        Some("failed") => "failed",
        Some("declined") | Some("cancelled") => "cancelled",
        _ if completed => "completed",
        _ => "running",
    }
}

/// A subagent's own turn starting or ending: its marker for the child thread (a `subagent_turn`
/// item, with the child's model), and its subagent running or ending as the turn did.
pub(super) fn child_turn(
    subagents: &mut super::codex_subagents::Subagents,
    child: &str,
    started: bool,
    turn: &Value,
) -> (ProviderItem, Option<ProviderItem>) {
    let turn_id = turn["id"].as_str().unwrap_or_default();
    let status = if started {
        "running"
    } else {
        match turn["status"].as_str() {
            Some("completed") => "completed",
            Some("interrupted") => "interrupted",
            _ => "failed",
        }
    };
    let mut marker = ProviderItem::new(format!("{turn_id}:turn"), "subagent_turn", status)
        .with("subagentThread", child)
        .with("nativeTurnId", turn_id);
    if let Some(model) = subagents.model(child) {
        marker = marker.with("model", model);
    }
    let changed = if started {
        subagents.child_turn_started(child)
    } else {
        subagents.child_turn_ended(child, status)
    };
    (marker, changed)
}

/// A subagent's own item (`item/started` or `item/completed` on the child's thread): the item,
/// tagged for the child thread, and what it changes on the parent's subagent (its running work
/// as progress, its final answer as result). The shared app-server handles these as they arrive
/// while the parent is idle, as a turn does.
pub(super) fn child_item(
    subagents: &mut super::codex_subagents::Subagents,
    child: &str,
    completed: bool,
    params: &Value,
) -> (Option<ProviderItem>, Vec<ProviderItem>) {
    let native = &params["item"];
    let turn = params["turnId"].as_str().unwrap_or_default();
    let item = map_item(native, completed).map(|mut item| {
        // A child's command is no background work of the parent's.
        item.fields.remove("completionWake");
        item.fields.insert("subagentThread".into(), json!(child));
        item.fields.insert("nativeTurnId".into(), json!(turn));
        item
    });
    let mut parent = Vec::new();
    let progress = match native["type"].as_str() {
        Some("commandExecution") => native["command"].as_str(),
        Some("dynamicToolCall") => native["title"].as_str().or(native["tool"].as_str()),
        _ => None,
    };
    parent.extend(progress.and_then(|line| subagents.child_progress(child, line)));
    let final_answer = matches!(
        native["phase"].as_str(),
        Some("final_answer" | "finalAnswer")
    );
    if completed && native["type"] == "agentMessage" && final_answer {
        let text = native["text"].as_str().unwrap_or_default();
        parent.extend(subagents.child_answered(child, text));
    }
    (item, parent)
}

/// A Codex thread item as a turn item, or `None` for items a client does not
/// render from the provider (the user's own message).
fn map_item(item: &Value, completed: bool) -> Option<ProviderItem> {
    let id = item["id"].as_str()?;
    let status = item_status(item, completed);
    let mapped = match item["type"].as_str()? {
        "agentMessage" => {
            let mut mapped = ProviderItem::new(id, "assistant_message", status)
                .with("text", item["text"].as_str().unwrap_or_default())
                .with("streaming", !completed);
            if let Some(phase) = item["phase"].as_str() {
                let phase = match phase {
                    "final_answer" | "finalAnswer" => "final_answer",
                    "commentary" => "commentary",
                    _ => "partial_answer",
                };
                mapped = mapped.with("phase", phase);
            }
            mapped
        }
        "reasoning" => {
            let joined = |key: &str| {
                item[key]
                    .as_array()
                    .map(|parts| {
                        parts
                            .iter()
                            .filter_map(|part| part.as_str().or(part["text"].as_str()))
                            .collect::<Vec<_>>()
                            .join("\n\n")
                    })
                    .unwrap_or_default()
            };
            let summary = joined("summary");
            let text = if summary.is_empty() {
                joined("content")
            } else {
                summary
            };
            ProviderItem::new(id, "reasoning", status)
                .with("text", text)
                .with("streaming", !completed)
        }
        "plan" => ProviderItem::new(id, "proposed_plan", status)
            .with("markdown", item["text"].as_str().unwrap_or_default())
            .with("streaming", !completed),
        "commandExecution" => {
            let mut mapped = ProviderItem::new(id, "command_execution", status)
                .with("input", item["command"].as_str().unwrap_or_default());
            if let Some(output) = item["aggregatedOutput"].as_str() {
                mapped = mapped.with("output", output);
            }
            if let Some(code) = item["exitCode"].as_i64() {
                mapped = mapped.with("exitCode", code);
            }
            // The reference wakes the agent when a command outlives its
            // turn, and marks the command so.
            mapped.with("completionWake", "always")
        }
        "fileChange" => {
            let changes = item["changes"].as_array()?;
            let first = changes.first()?;
            let details: Vec<Value> = changes
                .iter()
                .map(|change| {
                    let operation = change["kind"]["type"].as_str().unwrap_or("update");
                    match change["kind"]["move_path"].as_str() {
                        Some(to) => {
                            json!({"operation": operation, "path": to, "oldPath": change["path"]})
                        }
                        None => json!({"operation": operation, "path": change["path"]}),
                    }
                })
                .collect();
            let mut mapped = ProviderItem::new(id, "file_change", status)
                .with("fileName", first["path"].as_str().unwrap_or_default())
                .with("changes", details);
            if let Some(diff) = first["diff"].as_str() {
                mapped = mapped.with("diffStr", diff);
            }
            mapped
        }
        "mcpToolCall" => {
            let tool = item["tool"].as_str().unwrap_or_default();
            let name = match item["server"].as_str() {
                Some(server) => format!("{server}.{tool}"),
                None => tool.to_owned(),
            };
            let mut mapped = ProviderItem::new(id, "dynamic_tool", status)
                .with("toolName", name)
                .with("input", item["arguments"].clone());
            if !item["result"].is_null() {
                mapped = mapped.with("output", item["result"].clone());
            } else if !item["error"].is_null() {
                mapped = mapped.with("output", item["error"].clone());
            }
            mapped
        }
        "dynamicToolCall" => {
            let mut mapped = ProviderItem::new(id, "dynamic_tool", status)
                .with("toolName", item["tool"].clone())
                .with("input", item["arguments"].clone());
            if !item["contentItems"].is_null() {
                mapped = mapped.with("output", item["contentItems"].clone());
            }
            mapped
        }
        "webSearch" => {
            let mut mapped = ProviderItem::new(id, "web_search", status);
            if let Some(query) = item["query"].as_str().filter(|q| !q.is_empty()) {
                mapped = mapped.with("patterns", vec![query.to_owned()]);
            }
            mapped
        }
        _ => return None,
    };
    Some(mapped)
}

/// The reference's codexUsageLimitResetAt: the latest reset of the windows
/// used up, when every one of them names its reset.
fn usage_limit_reset_at(limits: &Value) -> Option<String> {
    if limits["limitId"].as_str().is_some_and(|id| id != "codex") {
        return None;
    }
    let exhausted: Vec<&Value> = ["primary", "secondary"]
        .iter()
        .map(|key| &limits[*key])
        .filter(|window| {
            window["usedPercent"]
                .as_f64()
                .is_some_and(|used| used >= 100.0)
        })
        .collect();
    if exhausted.is_empty() {
        return None;
    }
    let resets: Option<Vec<i64>> = exhausted.iter().map(|w| w["resetsAt"].as_i64()).collect();
    resets?
        .into_iter()
        .max()
        .map(|seconds| crate::auth_service::iso(seconds.saturating_mul(1000)))
}

fn error_code(info: &Value) -> Option<String> {
    match info {
        Value::String(code) => Some(code.clone()),
        Value::Object(map) => map.keys().next().cloned(),
        _ => None,
    }
}

/// The HTTP status of a Codex error's details, if it names one
/// (`codexErrorHttpStatus`).
fn http_status(info: &Value) -> Option<u64> {
    info.as_object()?.values().next()?["httpStatusCode"].as_u64()
}

/// The reference's codexUsageLimitError: a usage or rate limit, or retries
/// that ran out on a 429.
fn usage_limit_error(code: Option<&str>, info: &Value) -> bool {
    matches!(code, Some("usageLimitExceeded" | "rateLimitExceeded"))
        || info["responseTooManyFailedAttempts"]["httpStatusCode"].as_u64() == Some(429)
}

/// The reference's codexTerminalFailureClass for a Codex error.
fn failure_class(info: &Value, code: Option<&str>) -> &'static str {
    if usage_limit_error(code, info) {
        return "usage_limit";
    }
    let transport = [
        "responseStreamDisconnected",
        "responseStreamConnectionFailed",
        "httpConnectionFailed",
    ]
    .iter()
    .find_map(|key| info.get(key));
    if transport.is_some_and(|transport| transport["httpStatusCode"].is_null()) {
        return "transport_error";
    }
    "provider_error"
}

/// The reference's codexTerminalErrorNeedsEvidence: a code that says
/// nothing of why the turn failed.
fn needs_evidence(info: &Value, code: &str) -> bool {
    code == "other"
        || (code == "responseTooManyFailedAttempts"
            && info["responseTooManyFailedAttempts"]["httpStatusCode"]
                .as_u64()
                .is_none())
}

/// The reference's parseCodexRetryProgress: the attempt and the most there
/// are, from a notice such as "Reconnecting... 2/5".
fn retry_progress(message: &str) -> Option<(u64, u64)> {
    let bytes = message.as_bytes();
    let digits = |from: usize| {
        let end = bytes[from..]
            .iter()
            .position(|b| !b.is_ascii_digit())
            .map_or(bytes.len(), |n| from + n);
        (end, &message[from..end])
    };
    let word = |at: usize| {
        bytes
            .get(at)
            .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
    };
    let mut i = 0;
    while i < bytes.len() {
        // `\b(\d+)`: digits that start a word.
        if !bytes[i].is_ascii_digit() || (i > 0 && word(i - 1)) {
            i += 1;
            continue;
        }
        let (end, first) = digits(i);
        let mut j = end;
        while bytes.get(j).is_some_and(u8::is_ascii_whitespace) {
            j += 1;
        }
        if bytes.get(j) == Some(&b'/') {
            j += 1;
            while bytes.get(j).is_some_and(u8::is_ascii_whitespace) {
                j += 1;
            }
            if bytes.get(j).is_some_and(u8::is_ascii_digit) {
                let (last, second) = digits(j);
                // `(\d+)\b`: digits that end a word.
                if !word(last) {
                    let attempt = first.parse().ok()?;
                    let max = second.parse().ok()?;
                    return (attempt >= 1 && max >= 1).then_some((attempt, max));
                }
            }
        }
        i = end;
    }
    None
}

/// `initialize`'s params, as the reference opens an app-server.
fn initialize_params() -> Value {
    json!({
        "clientInfo": {"name": "T3 Code", "title": "T3 Code", "version": SERVER_VERSION},
        "capabilities": {
            "experimentalApi": true,
            "extensions": {"io.modelcontextprotocol/ui": {"mimeTypes": ["text/html;profile=mcp-app"]}},
            "optOutNotificationMethods": ["turn/diff/updated"],
        },
    })
}

fn supports_mcp_refresh(reply: &Value) -> bool {
    reply["userAgent"]
        .as_str()
        .and_then(|agent| agent.split_once('/'))
        .and_then(|(_, suffix)| suffix.split_whitespace().next())
        .and_then(crate::model_manifest::parse_semver)
        .is_some_and(|(major, minor, _, prerelease)| {
            major > 0 || minor > 164 || (minor == 164 && prerelease.is_empty())
        })
}

/// What `thread/start` and `thread/resume` carry: the reference's thread config, with the app
/// thread the CLI's shells report as theirs, the folder and the model. The turn carries the
/// runtime policy, as the reference sends it.
pub(super) fn thread_params(spec: &TurnSpec, provider: &ProviderTurn, refresh: bool) -> Value {
    let model = (!provider.model.trim().is_empty()).then(|| provider.model.clone());
    let mut config = json!({
        "tools.update_plan.enabled": true,
        "mcp_optional_startup_grace_ms": 10_000,
        "features.concurrent_reasoning_summaries": true,
    });
    // Older Codex releases reject this flag under strict configuration.
    if refresh {
        config["features.mcp_tool_list_changed"] = json!(true);
        config["suppress_unstable_features_warning"] = json!(true);
    }
    if let Some(effort) = &provider.reasoning_effort {
        config["model_reasoning_effort"] = json!(effort);
    }
    if !provider.app_thread_id.is_empty() {
        config["shell_environment_policy.set.T3CODE_THREAD_ID"] = json!(provider.app_thread_id);
    }
    // The user's servers first, as `codexUserMcpServers` does; T3's own
    // reserved names win if a malformed settings row slips through.
    for server in &provider.mcp_servers {
        let key = format!("mcp_servers.{}", server.name);
        config[key] = codex_mcp_server_entry(&server.transport);
    }
    if let Some(mcp) = &provider.mcp {
        // Only T3's servers, so MCP servers from the launch arguments survive.
        let server = json!({
            "url": mcp.url,
            "tool_timeout_sec": T3_MCP_TOOL_TIMEOUT_SEC,
            "http_headers": {"Authorization": mcp.authorization},
        });
        let mut all = server.clone();
        all["disabled_tools"] = json!(DIRECT_ONLY_T3_TOOLS);
        config["mcp_servers.t3-code"] = all;
        // Code Mode runs a blocking wait as a nested call the model keeps
        // polling; a direct-only registration makes it a plain tool call.
        let mut direct = server;
        direct["http_headers"]["t3-direct-tools"] = json!("1");
        direct["enabled_tools"] = json!(DIRECT_ONLY_T3_TOOLS);
        direct["omit_tools_from"] = json!(["code_mode", "deferred"]);
        config["mcp_servers.t3-code-direct"] = direct;
    }
    let mut thread_params = json!({"config": config, "cwd": spec.cwd});
    if let Some(model) = &model {
        thread_params["model"] = json!(model);
    }
    thread_params
}

/// What a loaded Codex thread was started or resumed with, as far as MCP
/// servers go: a changed route re-resumes the thread with its new config.
fn codex_mcp_load_key(provider: &ProviderTurn) -> Value {
    json!({
        "endpoint": provider.mcp.as_ref().map(|mcp| (&mcp.url, &mcp.authorization)),
        "servers": provider.mcp_servers,
        "fingerprint": provider.mcp_fingerprint,
    })
}

/// The user's MCP servers as `mcp_servers.<name>` keys
/// (`codexUserMcpServers`), leaving servers from Codex's own config alone.
fn codex_mcp_server_entry(transport: &Value) -> Value {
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
            "command": transport["command"].as_str().unwrap_or_default(),
            "args": transport["args"].as_array().cloned().unwrap_or_default(),
            "env": record(&transport["env"]),
        });
    }
    let mut entry = json!({
        "url": transport["url"].as_str().unwrap_or_default(),
        "http_headers": record(&transport["headers"]),
    });
    if let Some(oauth) = transport["oauth"].as_object() {
        if let Some(client_id) = oauth.get("clientId").and_then(Value::as_str) {
            let mut client = serde_json::Map::new();
            client.insert("client_id".into(), json!(client_id));
            if let Some(secret) = oauth
                .get("clientSecret")
                .and_then(|secret| secret["value"].as_str().or_else(|| secret.as_str()))
                .filter(|secret| !secret.is_empty())
            {
                client.insert("client_secret".into(), json!(secret));
            }
            entry["oauth"] = Value::Object(client);
        }
    }
    entry
}

/// Rewinds the provider thread the turn of `spec` would resume, as the reference's rollback does
/// (`revertCodexThreadAfterTurn` / `revertCodexThreadFromKnownTurns`): `thread/read` (its history
/// must be paginated), `thread/resume` when Codex no longer has it loaded, then `thread/turns/list`
/// newest first until the kept turn (or all known reverted turns) and `thread/revert` before the
/// oldest dropped turn. Nothing is sent for no turns.
pub(super) async fn rollback(
    servers: &std::sync::Arc<super::codex_server::Registry>,
    spec: &TurnSpec,
    provider: &ProviderTurn,
    rewind: &crate::workspace::ProviderRewind,
    log: &crate::local_services::provider_event_log::ProviderEventLog,
) -> Result<(), String> {
    if rewind.turns == 0 {
        return Ok(());
    }
    let thread = provider
        .resume
        .clone()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| "The provider thread has no Codex thread to roll back.".to_owned())?;
    let known_reverted: std::collections::HashSet<String> = rewind
        .later
        .iter()
        .filter_map(|id| id.as_ref().cloned())
        .collect();
    if rewind.target_ref.is_none() && known_reverted.is_empty() {
        return Err(format!(
            "Cannot roll back Codex thread {thread}: no recorded native turn IDs are available for the turns being removed."
        ));
    }
    let mut cli = super::codex_server::acquire(servers, spec, provider, log)
        .map_err(|error| format!("Failed to spawn Codex App Server process: {error}"))?;
    let server = cli.server.clone();
    let refresh = {
        let mut initialized = server.initialized.lock().await;
        if initialized.is_none() {
            let reply = call(&mut cli, "initialize", initialize_params()).await?;
            cli.write(&json!({"method": "initialized"}))
                .await
                .map_err(|e| e.to_string())?;
            *initialized = Some(supports_mcp_refresh(&reply));
        }
        initialized.unwrap_or(false)
    };
    let read = call(
        &mut cli,
        "thread/read",
        json!({"threadId": thread, "includeTurns": false}),
    )
    .await?;
    if read["thread"]["historyMode"] != "paginated" {
        return Err("Codex keeps this thread's history in a form it cannot roll back.".into());
    }
    if read["thread"]["status"]["type"] == "notLoaded" {
        let mut params = thread_params(spec, provider, refresh);
        params["threadId"] = json!(thread);
        params["excludeTurns"] = json!(true);
        call(&mut cli, "thread/resume", params).await?;
    }
    let before = if let Some(kept_turn_id) = rewind.target_ref.as_deref() {
        let mut oldest_reverted: Option<String> = None;
        let mut cursor = Value::Null;
        let mut visited = Vec::new();
        let limit = rewind.turns.saturating_add(1).min(100);
        'pages: loop {
            if visited.contains(&cursor) {
                return Err("Thread history pagination repeated a cursor.".into());
            }
            visited.push(cursor.clone());
            let page = call(
                &mut cli,
                "thread/turns/list",
                json!({"threadId": thread, "cursor": cursor, "limit": limit,
                    "sortDirection": "desc", "itemsView": "summary"}),
            )
            .await?;
            for turn in page["data"].as_array().into_iter().flatten() {
                if turn["id"].as_str() == Some(kept_turn_id) {
                    break 'pages oldest_reverted;
                }
                oldest_reverted = turn["id"].as_str().map(str::to_owned);
            }
            cursor = page["nextCursor"].clone();
            if cursor.is_null() {
                return Err(format!(
                    "Turn {kept_turn_id} is not in Codex thread {thread}."
                ));
            }
        }
    } else {
        let mut remaining = known_reverted;
        let mut before = None;
        let mut cursor = Value::Null;
        let mut visited = Vec::new();
        while !remaining.is_empty() {
            if visited.contains(&cursor) {
                return Err("Thread history pagination repeated a cursor.".into());
            }
            visited.push(cursor.clone());
            let page = call(
                &mut cli,
                "thread/turns/list",
                json!({"threadId": thread, "cursor": cursor, "limit": 100,
                    "sortDirection": "desc", "itemsView": "summary"}),
            )
            .await?;
            for turn in page["data"].as_array().into_iter().flatten() {
                if let Some(id) = turn["id"].as_str() {
                    if remaining.remove(id) {
                        before = Some(id.to_owned());
                    }
                }
            }
            cursor = page["nextCursor"].clone();
            if cursor.is_null() {
                break;
            }
        }
        before
    };
    match before {
        Some(before) => call(
            &mut cli,
            "thread/revert",
            json!({"threadId": thread, "beforeTurnId": before}),
        )
        .await
        .map(|_| ()),
        None => call(
            &mut cli,
            "thread/read",
            json!({"threadId": thread, "includeTurns": false}),
        )
        .await
        .map(|_| ()),
    }
}

/// A request on `cli` outside a turn: its reply, with whatever else arrives meanwhile left.
async fn call(
    cli: &mut super::codex_server::Conn,
    method: &str,
    params: Value,
) -> Result<Value, String> {
    let id = cli.next_id();
    cli.write(&json!({"id": id, "method": method, "params": params}))
        .await
        .map_err(|e| e.to_string())?;
    while let Some(line) = cli.next_line().await {
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if message.get("method").is_none() && message["id"].as_u64() == Some(id) {
            return match message.get("error") {
                Some(error) => Err(error["message"]
                    .as_str()
                    .unwrap_or("Codex refused the request.")
                    .to_owned()),
                None => Ok(message["result"].clone()),
            };
        }
    }
    Err("Codex App Server exited.".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_childs_items_and_turn_end_go_to_its_thread_and_its_subagent() {
        let mut subagents = super::super::codex_subagents::Subagents::default();
        let started = json!({"type": "subAgentActivity", "id": "call_1", "kind": "started",
            "agentThreadId": "c1", "agentPath": "/root/read"});
        subagents.activity(&started);
        let command = json!({"turnId": "t1", "item": {"type": "commandExecution", "id": "cmd_1",
            "command": "head -1 README.md", "status": "inProgress"}});
        let (item, parent) = child_item(&mut subagents, "c1", false, &command);
        let item = item.unwrap();
        assert_eq!(
            (
                item.fields["subagentThread"].as_str(),
                item.fields["nativeTurnId"].as_str()
            ),
            (Some("c1"), Some("t1"))
        );
        assert_eq!(parent[0].fields["progress"], "head -1 README.md");
        let answer = json!({"turnId": "t1", "item": {"type": "agentMessage", "id": "msg_1",
            "text": "# Title", "phase": "final_answer"}});
        let (_, parent) = child_item(&mut subagents, "c1", true, &answer);
        assert_eq!(parent[0].fields["result"], "# Title");
        let (marker, ended) = child_turn(
            &mut subagents,
            "c1",
            false,
            &json!({"id": "t1", "status": "completed"}),
        );
        assert_eq!(
            (
                marker.id.as_str(),
                marker.kind.as_str(),
                marker.status.as_str()
            ),
            ("t1:turn", "subagent_turn", "completed")
        );
        assert_eq!(ended.unwrap().status, "completed");
    }

    #[test]
    fn a_usage_limit_resets_when_its_last_exhausted_window_does() {
        let limits = json!({"limitId": "codex",
            "primary": {"usedPercent": 100, "resetsAt": 1_795_240_000},
            "secondary": {"usedPercent": 40, "resetsAt": 1_795_800_000}});
        assert_eq!(
            usage_limit_reset_at(&limits).as_deref(),
            Some("2026-11-21T05:46:40.000Z")
        );
        assert_eq!(
            usage_limit_reset_at(&json!({"primary": {"usedPercent": 100}})),
            None
        );
        assert_eq!(usage_limit_reset_at(&json!({"limitId": "other"})), None);
    }

    #[test]
    fn reads_retry_progress_as_the_reference_does() {
        assert_eq!(retry_progress("Reconnecting... 2/5"), Some((2, 5)));
        assert_eq!(
            retry_progress("Reconnecting... 3 / 10 attempts"),
            Some((3, 10))
        );
        assert_eq!(retry_progress("Reconnecting... waiting for network"), None);
        assert_eq!(retry_progress("Reconnecting... 0/5"), None);
        assert_eq!(retry_progress("v2/5"), None);
        assert_eq!(retry_progress("2/5x"), None);
        assert_eq!(retry_progress("a 1/2b then 4/7"), Some((4, 7)));
    }

    #[test]
    fn classes_codex_errors_as_the_reference_does() {
        let class = |info: Value| failure_class(&info, error_code(&info).as_deref());
        assert_eq!(class(json!("usageLimitExceeded")), "usage_limit");
        assert_eq!(
            class(json!({"responseTooManyFailedAttempts": {"httpStatusCode": 429}})),
            "usage_limit"
        );
        assert_eq!(
            class(json!({"responseStreamDisconnected": {"httpStatusCode": null}})),
            "transport_error"
        );
        assert_eq!(
            class(json!({"responseStreamDisconnected": {"httpStatusCode": 529}})),
            "provider_error"
        );
        assert_eq!(class(json!("other")), "provider_error");
    }

    #[test]
    fn maps_command_and_file_items() {
        let command = map_item(
            &json!({"type":"commandExecution","id":"c1","command":"ls","status":"completed",
                "aggregatedOutput":"a\n","exitCode":0}),
            true,
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(&command).unwrap(),
            json!({"id":"c1","type":"command_execution","status":"completed","title":null,
                "input":"ls","output":"a\n","exitCode":0,"completionWake":"always"})
        );
        let file = map_item(
            &json!({"type":"fileChange","id":"f1","status":"completed",
                "changes":[{"path":"a.txt","kind":{"type":"add"},"diff":"+hi\n"}]}),
            true,
        )
        .unwrap();
        assert_eq!(file.fields["fileName"], "a.txt");
        assert_eq!(file.fields["diffStr"], "+hi\n");
        assert_eq!(
            file.fields["changes"],
            json!([{"operation":"add","path":"a.txt"}])
        );
        assert!(map_item(&json!({"type":"userMessage","id":"u1"}), true).is_none());
    }

    #[test]
    fn refresh_requires_a_stable_codex_164_or_newer() {
        for (version, expected) in [
            ("0.163.1", false),
            ("0.164.0-beta.2", false),
            ("0.164.0", true),
            ("0.165.0-beta", true),
            ("1.0.0", true),
            ("other", false),
        ] {
            assert_eq!(
                supports_mcp_refresh(
                    &json!({"userAgent":format!("codex_cli_rs/{version} (linux)")})
                ),
                expected
            );
        }
        assert!(!supports_mcp_refresh(&json!({})));
    }

    #[test]
    fn thread_params_carry_routed_user_servers_and_the_reuse_key_follows_them() {
        let provider = ProviderTurn {
            mcp: Some(crate::workspace::provider::McpServer {
                url: "https://t3.example/mcp".into(),
                authorization: "Bearer t3-session".into(),
                browser_tools: false,
                device_tools: false,
            }),
            mcp_servers: vec![
                crate::workspace::provider::ProviderMcpServer {
                    name: "linear".into(),
                    transport: json!({
                        "type": "http",
                        "url": "https://t3.example/mcp/up/linear",
                        "headers": [{"name": "Authorization",
                            "value": "Bearer t3-session", "sensitive": true}],
                    }),
                },
                crate::workspace::provider::ProviderMcpServer {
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
        };
        let spec = TurnSpec {
            cwd: "/workspace".into(),
            ..Default::default()
        };
        let params = thread_params(&spec, &provider, true);
        assert_eq!(params["config"]["features.mcp_tool_list_changed"], true);
        assert_eq!(params["config"]["suppress_unstable_features_warning"], true);
        assert!(thread_params(&spec, &provider, false)["config"]
            .get("features.mcp_tool_list_changed")
            .is_none());
        assert_eq!(
            params["config"]["mcp_servers.linear"],
            json!({"url": "https://t3.example/mcp/up/linear",
                "http_headers": {"Authorization": "Bearer t3-session"}})
        );
        assert_eq!(
            params["config"]["mcp_servers.docs"],
            json!({"command": "docs-mcp", "args": ["--stdio"],
                "env": {"DOCS_TOKEN": "configured"}})
        );
        assert_eq!(
            params["config"]["mcp_servers.t3-code"]["http_headers"]["Authorization"],
            json!("Bearer t3-session")
        );
        let first = codex_mcp_load_key(&provider);
        let mut same = provider.clone();
        assert_eq!(first, codex_mcp_load_key(&same));
        same.mcp_fingerprint = "fingerprint-b".into();
        assert_ne!(first, codex_mcp_load_key(&same));
        let mut removed = provider.clone();
        removed.mcp_servers.pop();
        assert_ne!(first, codex_mcp_load_key(&removed));
    }
}

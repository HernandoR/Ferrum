//! Provider turns: run a coding agent's CLI for one turn and translate its
//! protocol into [`ProviderEvent`]s.
//!
//! A Claude turn writes its prompt to the CLI its thread keeps running
//! ([`claude_sessions`]), or starts one that continues the thread's native
//! session. Codex turns run in the app-server their provider instance
//! shares across threads ([`codex_server`]), as the reference's do.
//! The thread's runtime mode decides what the CLI may do without asking;
//! every approval or question it still asks waits for the user (see
//! [`requests`]).
mod acp;
mod claude;
mod claude_background;
mod claude_forks;
mod claude_sessions;
mod claude_subagents;
mod codex;
mod codex_audio;
mod codex_server;
mod codex_subagents;
pub(crate) mod copilot;
mod muse;
mod opencode;
mod opencode2;
pub(crate) mod pi;
mod read_only_command;
mod requests;
mod sign_in;

pub(crate) use codex_server::Registry as CodexServers;

/// Only the local workspace has a relay. A remote agentd must keep its
/// command servers on the machine where the provider runs.
#[derive(Clone, Default)]
pub(crate) struct ProviderGateway {
    sign_in: std::sync::Arc<crate::mcp_gateway::relay::GatewaySignIn>,
    commands: Option<crate::mcp_gateway::relay::Registry>,
}

/// The provider processes a workspace keeps across turns: each Codex
/// instance's shared app-server, and each thread's Claude CLI.
#[derive(Default)]
pub(crate) struct ProviderProcesses {
    // Sibling instances can share an executable. Only a local turn of the
    // same driver has to wait while its installer owns the write side.
    gates: std::sync::Mutex<
        std::collections::HashMap<String, std::sync::Arc<tokio::sync::RwLock<()>>>,
    >,
    codex: std::sync::Arc<CodexServers>,
    claude: std::sync::Arc<claude_sessions::Sessions>,
    acp: std::sync::Arc<acp::Sessions>,
    pi: std::sync::Arc<pi::Sessions>,
    muse: std::sync::Arc<muse::Sessions>,
    opencode: std::sync::Arc<opencode::Sessions>,
    /// Where the provider processes' protocol frames are recorded.
    events: ProviderEventLog,
    gateway: std::sync::OnceLock<ProviderGateway>,
}

impl ProviderProcesses {
    pub(crate) fn provider_pids(&self) -> crate::host_resources::ProviderPids {
        let mut pids = self.events.provider_pids();
        if let Some(commands) = self.gateway.get().and_then(|g| g.commands.as_ref()) {
            pids.extend(commands.command_pids());
        }
        pids
    }
    pub(crate) fn installation_gate(
        &self,
        driver: &str,
    ) -> std::sync::Arc<tokio::sync::RwLock<()>> {
        self.gates
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(driver.to_owned())
            .or_default()
            .clone()
    }

    /// Processes whose protocol frames go to `events`' per-thread logs.
    pub(crate) fn with_event_log(events: ProviderEventLog) -> Self {
        Self {
            events,
            ..Self::default()
        }
    }

    /// Run OpenCode turns on the managed servers `owners` keeps (the status
    /// checks'), as the reference has one OpenCode 2 server per instance.
    pub(crate) fn share_opencode_servers(&self, owners: crate::provider_status::opencode::Owners) {
        self.opencode.share_servers(owners);
    }

    pub(crate) fn share_gateway(
        &self,
        registry: crate::mcp_gateway::relay::Registry,
        managed: bool,
    ) {
        let _ = self.gateway.set(ProviderGateway {
            sign_in: registry.gateway_sign_in(),
            commands: (!managed).then_some(registry),
        });
    }

    pub(crate) fn invalidate_codex_login(&self, instance: &str) {
        self.codex.retire(instance);
    }

    /// Unload a detached thread's native thread or session: its Codex thread
    /// from its instance's app-server, its Claude CLI closed.
    pub(crate) fn unload_thread(&self, instance: &str, thread: &str) {
        codex_server::unload_thread(&self.codex, instance, thread);
        self.claude.close(thread);
        self.acp.close(thread);
        self.pi.close(thread);
        self.muse.close(thread);
        self.opencode.close(thread);
    }

    /// The wakes idle Claude CLIs report; taken once.
    pub(crate) fn take_wakes(
        &self,
    ) -> Option<mpsc::UnboundedReceiver<crate::workspace::provider::ProviderWake>> {
        self.claude.take_wakes()
    }

    /// What idle Claude CLIs report as it arrives; taken once.
    pub(crate) fn take_idle_events(
        &self,
    ) -> Option<mpsc::UnboundedReceiver<crate::workspace::provider::ProviderIdleEvent>> {
        self.claude.take_idle_events()
    }

    /// The continuation for `wake` ended without starting.
    pub(crate) fn retire_wake(&self, wake: &crate::workspace::provider::ProviderWake) {
        if crate::workspace::provider::is_acp(&wake.driver) {
            self.acp.retire_wake(&wake.app_thread_id, wake.token);
        } else {
            self.claude.retire_wake(&wake.native_thread_id, wake.token);
        }
    }

    /// Stop them all (the server is shutting down), once their turns ended
    /// or after `grace`.
    pub(crate) async fn shutdown(&self, grace: std::time::Duration) {
        codex_server::shutdown(&self.codex, grace).await;
        self.claude.shutdown().await;
        self.acp.shutdown().await;
        self.pi.shutdown().await;
        self.muse.shutdown().await;
        self.opencode.shutdown().await;
        if let Some(commands) = self.gateway.get().and_then(|g| g.commands.as_ref()) {
            commands.stop_commands();
        }
        self.events.flush().await;
    }
}
pub(crate) use requests::respond;

use super::provider_event_log::{Direction, Protocol, ProtocolLog, ProviderEventLog};
use crate::workspace::provider::{
    ProviderFailure, ProviderItem, ThreadDisposition, TokenUsage, TurnStatus, CODEX,
};
use crate::workspace::{ProviderEvent, TurnEvent, TurnExit, TurnSpec};
use std::process::Stdio;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout},
    sync::{mpsc, oneshot},
};

/// Start a provider turn. Its events arrive on the returned channel and end
/// with `Exited`.
pub(crate) fn start(
    spec: TurnSpec,
    cancel: oneshot::Receiver<()>,
    processes: std::sync::Arc<ProviderProcesses>,
) -> anyhow::Result<mpsc::UnboundedReceiver<TurnEvent>> {
    let mut provider = spec
        .provider
        .clone()
        .ok_or_else(|| anyhow::anyhow!("the turn names no provider"))?;
    if !crate::workspace::provider::runs_turns(&provider.driver) {
        anyhow::bail!("provider driver `{}` cannot run turns", provider.driver);
    }
    let (events, receiver) = mpsc::unbounded_channel();
    let sink = Sink::new(
        events,
        provider.driver.clone(),
        spec.turn_id.clone(),
        processes.events.clone(),
    );
    // As the reference opens a session: only in a folder that exists.
    if !std::path::Path::new(&spec.cwd).is_dir() {
        let failure = crate::workspace::provider::workspace_missing(&spec.cwd);
        sink.finish(TurnEnd::failed(failure, ThreadDisposition::Reusable));
        return Ok(receiver);
    }
    let responses = requests::register(&spec.turn_id);
    let gateway = processes.gateway.get().cloned().unwrap_or_default();
    let gate = processes.installation_gate(&provider.driver);
    tokio::spawn(async move {
        let mut cancel = cancel;
        let _turn = tokio::select! {
            lease = gate.read() => lease,
            _ = &mut cancel => return sink.finish(TurnEnd::interrupted(true)),
        };
        if provider.driver == CODEX {
            // A subagent that ends after its parent's turn wakes the parent.
            processes.codex.share_wakes(processes.claude.wake_sender());
            // What it does meanwhile is recorded as it arrives.
            processes
                .codex
                .share_idle_events(processes.claude.idle_sender());
            Box::pin(codex::run(
                spec,
                provider,
                cancel,
                responses,
                sink,
                processes.codex.clone(),
                gateway,
            ))
            .await;
        } else if provider.driver == crate::workspace::provider::PI {
            Box::pin(pi::run(
                spec,
                provider,
                cancel,
                responses,
                sink,
                processes.pi.clone(),
            ))
            .await;
        } else if provider.driver == crate::workspace::provider::COPILOT {
            Box::pin(copilot::run(spec, provider, cancel, responses, sink)).await;
        } else if provider.driver == crate::workspace::provider::MUSE {
            Box::pin(muse::run(
                spec,
                provider,
                cancel,
                responses,
                sink,
                processes.muse.clone(),
            ))
            .await;
        } else if provider.driver == crate::workspace::provider::OPENCODE {
            // A configured server may run on another host, with its own
            // environment and filesystem. Leave that server's commands alone.
            if let Some(commands) = gateway.commands {
                if provider
                    .opencode
                    .as_ref()
                    .is_none_or(|config| config.server_url.trim().is_empty())
                {
                    commands.relay_commands(&spec, &mut provider, |_| true);
                } else {
                    commands.clear_commands(&provider);
                }
            }
            Box::pin(opencode::run(
                spec,
                provider,
                cancel,
                responses,
                sink,
                processes.opencode.clone(),
            ))
            .await;
        } else if crate::workspace::provider::is_acp(&provider.driver) {
            // ACP's existing stdio bridge reaches these routes on agents
            // without native HTTP MCP support.
            if let Some(commands) = gateway.commands {
                commands.relay_commands(&spec, &mut provider, |_| true);
            }
            Box::pin(acp::run(
                spec,
                provider,
                cancel,
                responses,
                sink,
                processes.acp.clone(),
                processes.claude.wake_sender(),
            ))
            .await;
        } else {
            Box::pin(claude::run(
                spec,
                provider,
                cancel,
                responses,
                sink,
                processes.claude.clone(),
                gateway.sign_in,
            ))
            .await;
        }
    });
    Ok(receiver)
}

/// The models the provider's CLI lists, launched as a turn of `spec` would
/// launch it. Only Codex lists them (`model/list`).
pub(crate) async fn list_models(spec: TurnSpec) -> anyhow::Result<Vec<serde_json::Value>> {
    let provider = spec
        .provider
        .clone()
        .ok_or_else(|| anyhow::anyhow!("the request names no provider"))?;
    if provider.driver != CODEX {
        anyhow::bail!("provider driver `{}` lists no models", provider.driver);
    }
    codex::list_models(&spec, &provider).await
}

/// A provider-native MCP sign-in (or reconnect) on the live session `session`
/// names: the reference's `mcpSignIn`, through the CLI the thread keeps
/// running. Never starts a session or a CLI for it.
pub(crate) async fn mcp_sign_in(
    processes: &ProviderProcesses,
    session: &crate::workspace::ProviderLiveSession,
    action: &crate::workspace::ProviderMcpSignIn,
) -> crate::workspace::ProviderMcpSignInOutcome {
    sign_in::run(processes, session, action).await
}

/// Rewinds the provider thread a turn of `spec` would resume, as the reference's rollback
/// does: Codex reverts its thread's last turns; OpenCode 1.x forks its session at the boundary,
/// and the fork is the native thread the conversation goes on in.
pub(crate) async fn rollback(
    processes: &ProviderProcesses,
    spec: TurnSpec,
    rewind: crate::workspace::ProviderRewind,
) -> Result<crate::workspace::ProviderRewound, String> {
    let provider = spec
        .provider
        .clone()
        .ok_or_else(|| "The rollback names no provider.".to_owned())?;
    match provider.driver.as_str() {
        CODEX => codex::rollback(
            &processes.codex,
            &spec,
            &provider,
            &rewind,
            &processes.events,
        )
        .await
        .map(|()| crate::workspace::ProviderRewound::default()),
        crate::workspace::provider::COPILOT => copilot::rollback(&spec, &provider, &rewind).await,
        crate::workspace::provider::OPENCODE => {
            opencode::rollback(
                spec.clone(),
                provider,
                rewind,
                processes.opencode.clone(),
                processes.events.clone(),
            )
            .await
        }
        crate::workspace::provider::PI => match rewind.boundary.clone() {
            Some(entry) => pi::rollback(spec.clone(), provider, entry, processes.pi.clone()).await,
            None => Ok(crate::workspace::ProviderRewound::default()),
        },
        // Claude: nothing is sent; the held CLI (which still has the dropped turns) closes, and
        // the next turn resumes at the target turn's last message (the head).
        crate::workspace::provider::CLAUDE_AGENT => {
            if let Some(session) = provider.resume.as_deref().filter(|id| !id.is_empty()) {
                processes.claude.rewind(session);
            }
            Ok(crate::workspace::ProviderRewound {
                native_thread: None,
                head: Some(rewind.target_ref),
            })
        }
        driver => Err(format!(
            "Rolling back a {driver} conversation is not supported yet."
        )),
    }
}

/// Keep only the originating run and any prompt whose attachments would be lost.
#[derive(Clone, Debug)]
struct Suggestion {
    run_id: String,
    attachment_prompt: Option<String>,
}

impl Suggestion {
    fn for_turn(spec: &TurnSpec) -> Option<Self> {
        let provider = spec.provider.as_ref()?;
        (provider.prompt_suggestions && !provider.continuation).then(|| Self {
            run_id: spec.turn_id.clone(),
            attachment_prompt: (!provider.attachments.is_empty())
                .then(|| spec.prompt.trim().to_lowercase()),
        })
    }

    fn event(&self, value: &serde_json::Value) -> Option<ProviderEvent> {
        let text = value.as_str()?.trim();
        if text.is_empty()
            || text.starts_with("Delegated task")
            || self
                .attachment_prompt
                .as_ref()
                .is_some_and(|prompt| prompt == &text.to_lowercase())
        {
            return None;
        }
        Some(ProviderEvent::PromptSuggestion {
            run_id: self.run_id.clone(),
            text: text.to_owned(),
        })
    }
}

#[test]
fn suggestions_do_not_repeat_attachments_or_background_wakes() {
    let route = Suggestion {
        run_id: "r".into(),
        attachment_prompt: Some("review this".into()),
    };
    for text in [" ", " Review THIS ", "Delegated task finished"] {
        assert!(route.event(&text.into()).is_none());
    }
    assert!(
        matches!(route.event(&" Commit it ".into()), Some(ProviderEvent::PromptSuggestion {run_id,text}) if run_id=="r" && text=="Commit it")
    );
}

/// Where a turn's events go.
#[derive(Clone)]
pub(crate) struct Sink {
    events: mpsc::UnboundedSender<TurnEvent>,
    driver: String,
    /// The turn's id, under which its answers arrive.
    turn_id: String,
    /// Items reported as running and not finished since, in order.
    open: std::sync::Arc<std::sync::Mutex<Vec<ProviderItem>>>,
    /// A Codex turn's token usage, held to go with its end.
    usage: std::sync::Arc<std::sync::Mutex<Option<ProviderEvent>>>,
    /// The native thread the turn's end reports (a new Claude session's
    /// own id), held to go with the end.
    thread_report: std::sync::Arc<std::sync::Mutex<Option<ProviderEvent>>>,
    /// The background tasks the turn's end reports (Claude's completed
    /// provider thread lists them).
    tasks_report: std::sync::Arc<std::sync::Mutex<Option<ProviderEvent>>>,
    /// The provider turn the turn's end reports (Pi's model and
    /// conversation head), held to go with the end.
    turn_report: std::sync::Arc<std::sync::Mutex<Option<ProviderEvent>>>,
    /// The provider event logs the turn's protocol frames go to.
    log: ProviderEventLog,
}

impl Sink {
    fn new(
        events: mpsc::UnboundedSender<TurnEvent>,
        driver: String,
        turn_id: String,
        log: ProviderEventLog,
    ) -> Self {
        Self {
            events,
            driver,
            turn_id,
            log,
            open: std::sync::Arc::default(),
            usage: std::sync::Arc::default(),
            thread_report: std::sync::Arc::default(),
            tasks_report: std::sync::Arc::default(),
            turn_report: std::sync::Arc::default(),
        }
    }
    /// The recorder for a provider process this turn starts, speaking
    /// `protocol` for `thread`; `None` when no logs are kept.
    fn protocol_log(&self, protocol: Protocol, thread: &str) -> Option<ProtocolLog> {
        self.log.protocol(protocol, Some(thread))
    }
    /// Report `event` (a `provider_thread.updated`) with the turn's end.
    fn report_thread_at_end(&self, event: ProviderEvent) {
        if let Ok(mut report) = self.thread_report.lock() {
            *report = Some(event);
        }
    }
    /// Report `event` (a `provider_turn.updated`) with the turn's end, as
    /// the reference writes the ended turn in one update.
    fn report_turn_at_end(&self, event: ProviderEvent) {
        if let Ok(mut report) = self.turn_report.lock() {
            *report = Some(event);
        }
    }
    /// Report `event` (the turn's last usage) with the turn's end, as the
    /// reference writes it in the ended turn's update (Pi's final session
    /// statistics).
    fn report_usage_at_end(&self, event: ProviderEvent) {
        if let Ok(mut usage) = self.usage.lock() {
            *usage = Some(event);
        }
    }
    /// Report `event` (a `background_tasks.updated`) with the turn's end.
    fn report_at_end(&self, event: ProviderEvent) {
        if let Ok(mut report) = self.tasks_report.lock() {
            *report = Some(event);
        }
    }
    fn send(&self, event: ProviderEvent) {
        // A Codex or ACP turn's usage goes with its end; Claude's adapter
        // reports it on its own first.
        if let (ProviderEvent::TurnUsage { .. }, true) = (
            &event,
            self.driver == CODEX || crate::workspace::provider::is_acp(&self.driver),
        ) {
            if let Ok(mut usage) = self.usage.lock() {
                *usage = Some(event);
                return;
            }
        }
        if let ProviderEvent::TurnItem { item } = &event {
            if let Ok(mut open) = self.open.lock() {
                open.retain(|known| known.id != item.id);
                if item.status == "running" {
                    open.push(item.clone());
                }
            }
        }
        let _ = self.events.send(TurnEvent::Provider(event));
    }
    /// The turn's terminal event, and the exit to report once its process is
    /// done with. Items still running end first: interrupted or failed with
    /// the turn, otherwise cancelled (save a completed Codex turn's commands
    /// and subagents).
    fn terminate(&self, end: TurnEnd) -> TurnExit {
        if !self.turn_id.is_empty() {
            requests::unregister(&self.turn_id);
        }
        let open = self
            .open
            .lock()
            .map(|mut open| std::mem::take(&mut *open))
            .unwrap_or_default();
        // An interrupted turn's open items end interrupted, as the
        // reference closes them.
        let closed = match end.status {
            TurnStatus::Failed => "failed",
            TurnStatus::Interrupted => "interrupted",
            _ => "cancelled",
        };
        // A Codex turn's end goes with what it closes: its usage and its
        // open items, as the reference writes them together.
        let mut closing: Vec<ProviderEvent> = [
            &self.turn_report,
            &self.thread_report,
            &self.tasks_report,
            &self.usage,
        ]
        .into_iter()
        .filter_map(|held| held.lock().ok().and_then(|mut held| held.take()))
        .collect();
        closing.extend(end.closing);
        for mut item in open {
            // A Codex command can outlive a completed turn, as background
            // work; the reference ends only an interrupted or failed turn's.
            if end.status == TurnStatus::Completed
                && (item.kind == "subagent"
                    || (self.driver == CODEX && item.kind == "command_execution"))
            {
                // (A native subagent's child runs on, and reports when it ends.)
                continue;
            }
            // The reference's ACP, Pi and OpenCode 1.x adapters settle open tools only when their
            // turn completes or is interrupted: a failed turn's stay running. (OpenCode 2's
            // adapter ends them interrupted itself before its turn's end.)
            if end.status == TurnStatus::Failed
                && crate::workspace::provider::failed_turn_keeps_tools_running(&self.driver)
            {
                continue;
            }
            item.status = closed.into();
            // The reference rebuilds an interrupted command without it.
            if end.status == TurnStatus::Interrupted {
                item.fields.remove("completionWake");
            }
            if item.fields.contains_key("streaming") {
                item.fields.insert("streaming".into(), false.into());
            }
            // Claude's adapter closes its open tool calls before it reports
            // the turn's end; Codex's turn end closes its items.
            if self.driver == CODEX {
                closing.push(ProviderEvent::TurnItem { item });
            } else {
                self.send(ProviderEvent::TurnItem { item });
            }
        }
        if let Some(item) = end.failure_item {
            closing.push(ProviderEvent::TurnItem { item: *item });
        }
        let success = end.status == TurnStatus::Completed;
        self.send(ProviderEvent::TurnTerminal {
            status: end.status,
            failure: end.failure,
            thread_disposition: end.disposition,
            driver: Some(self.driver.clone()),
            closing,
        });
        TurnExit {
            success,
            cancelled: end.cancelled,
            status: end.status.as_str().into(),
        }
    }

    /// The turn's end: its terminal event, then its exit.
    fn finish(&self, end: TurnEnd) {
        let exit = self.terminate(end);
        self.exited(exit);
    }

    /// The turn's process is done with: nothing more comes from it.
    fn exited(&self, exit: TurnExit) {
        let _ = self.events.send(TurnEvent::Exited(exit));
    }
}

/// How a turn ended.
pub(crate) struct TurnEnd {
    status: TurnStatus,
    failure: Option<ProviderFailure>,
    failure_item: Option<Box<ProviderItem>>,
    closing: Vec<ProviderEvent>,
    disposition: ThreadDisposition,
    cancelled: bool,
}

impl TurnEnd {
    /// OpenCode reports the last model call and whole-turn totals in the
    /// ended provider turn, even when no model call completed.
    fn with_usage(mut self, last_call: Option<TokenUsage>, turn: serde_json::Value) -> Self {
        if let Some(usage) = last_call {
            self.closing.push(ProviderEvent::Usage { usage });
        }
        self.closing.push(ProviderEvent::TurnUsage { usage: turn });
        self
    }

    fn completed() -> Self {
        Self {
            status: TurnStatus::Completed,
            failure: None,
            failure_item: None,
            closing: Vec::new(),
            disposition: ThreadDisposition::Reusable,
            cancelled: false,
        }
    }
    fn interrupted(cancelled: bool) -> Self {
        Self {
            status: TurnStatus::Interrupted,
            failure: None,
            failure_item: None,
            closing: Vec::new(),
            disposition: ThreadDisposition::Reusable,
            cancelled,
        }
    }
    fn failed(failure: ProviderFailure, disposition: ThreadDisposition) -> Self {
        Self {
            status: TurnStatus::Failed,
            failure: Some(failure),
            failure_item: None,
            closing: Vec::new(),
            disposition,
            cancelled: false,
        }
    }
}

/// Turns a session detach stopped (by turn id), which a driver whose
/// session is the thread's own process ends instead of interrupting.
static DETACHED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Mark `turn_id` as stopped by a session detach, before its cancel fires.
pub(crate) fn mark_detached(turn_id: &str) {
    if let Ok(mut detached) = DETACHED.lock() {
        detached.push(turn_id.to_owned());
    }
}

/// Whether `turn_id` was detached, forgetting it.
fn take_detached(turn_id: &str) -> bool {
    DETACHED.lock().is_ok_and(|mut detached| {
        let before = detached.len();
        detached.retain(|id| id != turn_id);
        detached.len() != before
    })
}

/// How the reference ends a turn whose session a thread change detached
/// by stopping its process: the event stream closed.
fn detached_failure() -> ProviderFailure {
    ProviderFailure::new("unknown", crate::workspace::provider::CODEX_STREAM_CLOSED)
}

/// The CLI of one provider turn: its process and protocol streams.
pub(crate) struct Cli {
    _agent: Option<crate::host_resources::Agent>,
    child: Child,
    stdin: Option<ChildStdin>,
    lines: Lines<BufReader<ChildStdout>>,
    /// Lines read while no turn ran (an idle Claude CLI's own wake), which
    /// the next turn handles first.
    buffered: std::collections::VecDeque<String>,
    /// The background tasks a Claude session runs (`local_bash` commands), whose end
    /// while no turn runs is reported with the wake it starts.
    pub(crate) background: claude_background::Roster,
    /// The native subagents a Claude session runs, which outlive the turn that started them
    /// (a background subagent reports to the turn its end wakes).
    pub(crate) subagents: claude_subagents::ClaudeSubagents,
    /// The end of the CLI's standard error, for recognizing known refusals.
    stderr_tail: std::sync::Arc<std::sync::Mutex<String>>,
    /// The task reading standard error, until it has read all of it.
    stderr_reader: Option<tokio::task::JoinHandle<()>>,
    /// Where the lines it reads and writes are recorded.
    log: Option<ProtocolLog>,
}

/// What a CLI is launched with.
pub(crate) struct Launch<'a> {
    pub program: String,
    pub args: Vec<String>,
    /// The variable naming the CLI's home, set when `home` is not empty.
    pub home_var: &'static str,
    pub home: &'a str,
    pub extra_env: Vec<(String, String)>,
    /// Where its protocol lines are recorded.
    pub log: Option<ProtocolLog>,
}

impl Cli {
    /// Start the CLI in the turn's directory with the turn's environment.
    /// The CLI leads its own process group, so stopping it stops the
    /// commands it ran too.
    pub(crate) fn spawn(spec: &TurnSpec, launch: Launch<'_>) -> std::io::Result<Self> {
        let mut command = crate::login_shell::tokio_command(&launch.program);
        for (name, _) in std::env::vars_os() {
            let text = name.to_string_lossy();
            if spec
                .env_remove
                .iter()
                .any(|removed| text.eq_ignore_ascii_case(removed))
            {
                command.env_remove(&name);
            }
        }
        if !launch.home.trim().is_empty() {
            command.env(launch.home_var, launch.home);
        }
        for (name, value) in spec.env.iter().chain(&launch.extra_env) {
            command.env(name, value);
        }
        #[cfg(unix)]
        command.process_group(0);
        let mut child = command
            .args(&launch.args)
            .current_dir(&spec.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().expect("stdout is piped");
        let stderr_tail = std::sync::Arc::default();
        // The CLI's own diagnostics can hold private text, so they stay in
        // this process's log rather than in turn events.
        let stderr_reader = child.stderr.take().map(|stderr| {
            tokio::spawn(log_stderr(
                launch.program.clone(),
                stderr,
                std::sync::Arc::clone(&stderr_tail),
            ))
        });
        Ok(Self {
            _agent: launch
                .log
                .as_ref()
                .and_then(|log| log.track(child.id(), &spec.provider.as_ref()?.driver)),
            child,
            stdin,
            lines: BufReader::new(stdout).lines(),
            buffered: Default::default(),
            background: Default::default(),
            subagents: Default::default(),
            stderr_tail,
            stderr_reader,
            log: launch.log,
        })
    }

    /// Where the CLI's protocol lines are recorded.
    pub(crate) fn log(&self) -> Option<&ProtocolLog> {
        self.log.as_ref()
    }

    /// Whether the CLI's standard error so far contains `needle`.
    /// The last few KiB the CLI wrote to stderr.
    pub(crate) fn stderr_tail(&self) -> String {
        self.stderr_tail
            .lock()
            .map(|tail| tail.clone())
            .unwrap_or_default()
    }

    pub(crate) fn stderr_contains(&self, needle: &str) -> bool {
        self.stderr_tail
            .lock()
            .map(|tail| tail.contains(needle))
            .unwrap_or(false)
    }

    /// The next protocol line, or `None` once the CLI closed its output:
    /// first those read while it was idle.
    pub(crate) async fn next_line(&mut self) -> Option<String> {
        if let Some(line) = self.buffered.pop_front() {
            return Some(line);
        }
        self.read_line().await
    }

    /// Keep a line read while no turn ran, for the next turn.
    pub(crate) fn buffer_line(&mut self, line: String) {
        self.buffered.push_back(line);
    }

    /// The lines read while no turn ran, in order.
    pub(crate) fn buffered_lines(&self) -> impl Iterator<Item = &str> {
        self.buffered.iter().map(String::as_str)
    }

    /// Drop all buffered ACP lines when a wake is retired (after any buffered
    /// requests have already been refused).
    pub(crate) fn drop_buffered_acp_updates(&mut self) {
        self.buffered.clear();
    }

    /// Drop the buffered wake a continuation would have shown: through its
    /// `result`, or all of it when it has not ended.
    pub(crate) fn drop_buffered_wake(&mut self) {
        let end = self.buffered.iter().position(|line| {
            claude_sessions::wake_boundary(line)
                && serde_json::from_str::<serde_json::Value>(line)
                    .is_ok_and(|message| message["type"] == "result")
        });
        match end {
            Some(end) => drop(self.buffered.drain(..=end)),
            None => self.buffered.clear(),
        }
    }

    /// The next line the CLI writes, or `None` once it closed its output.
    /// Cancel safe.
    pub(crate) async fn read_line(&mut self) -> Option<String> {
        loop {
            match self.lines.next_line().await {
                Ok(Some(line)) if line.trim().is_empty() => continue,
                Ok(Some(line)) => {
                    if let Some(log) = &self.log {
                        log.line(Direction::Incoming, &line);
                    }
                    return Some(line);
                }
                Ok(None) => return None,
                Err(_) => return None,
            }
        }
    }

    /// Write one protocol message as a line.
    pub(crate) async fn write(&mut self, message: &serde_json::Value) -> std::io::Result<()> {
        let Some(stdin) = self.stdin.as_mut() else {
            return Err(std::io::ErrorKind::BrokenPipe.into());
        };
        let mut line = message.to_string();
        if let Some(log) = &self.log {
            log.line(Direction::Outgoing, &line);
        }
        line.push('\n');
        stdin.write_all(line.as_bytes()).await?;
        stdin.flush().await
    }

    /// Kill the CLI and everything it started, now, keeping the handle so
    /// its closed output still ends the turn.
    /// Whether the CLI is still running.
    pub(crate) fn alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    pub(crate) fn kill_now(&mut self) {
        drop(self.stdin.take());
        #[cfg(unix)]
        if let Some(pid) = self.child.id().and_then(|pid| i32::try_from(pid).ok()) {
            // SAFETY: kill(2) with a negative pid signals that process group;
            // it touches no memory of ours.
            unsafe { libc::kill(-pid, libc::SIGKILL) };
        }
        let _ = self.child.start_kill();
    }

    /// Stop the CLI and everything it started.
    pub(crate) async fn stop(mut self) {
        if let Some(log) = &self.log {
            log.closing();
        }
        drop(self.stdin.take());
        #[cfg(unix)]
        if let Some(pid) = self.child.id().and_then(|pid| i32::try_from(pid).ok()) {
            // SAFETY: kill(2) with a negative pid signals that process group;
            // it touches no memory of ours.
            unsafe { libc::kill(-pid, libc::SIGKILL) };
        }
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }

    /// Close the CLI's input and give it a moment to exit on its own, then
    /// stop it.
    pub(crate) async fn close(mut self) {
        drop(self.stdin.take());
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), self.child.wait()).await;
        self.stop().await;
    }

    /// How the CLI exited, if it has. Once it has, its standard error is
    /// read to the end (briefly), so `stderr_contains` sees all of it.
    pub(crate) async fn exit_status(&mut self) -> Option<std::process::ExitStatus> {
        let status = tokio::time::timeout(std::time::Duration::from_secs(2), self.child.wait())
            .await
            .ok()
            .and_then(Result::ok);
        if let Some(reader) = self.stderr_reader.take().filter(|_| status.is_some()) {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(1), reader).await;
        }
        status
    }
}

async fn log_stderr(
    program: String,
    stderr: impl AsyncRead + Unpin,
    tail: std::sync::Arc<std::sync::Mutex<String>>,
) {
    const TAIL: usize = 8 * 1024;
    let mut lines = BufReader::new(stderr).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        tracing::debug!(target: "provider_turns", program = %program, "{line}");
        if let Ok(mut tail) = tail.lock() {
            tail.push_str(&line);
            tail.push('\n');
            if tail.len() > TAIL {
                let mut cut = tail.len() - TAIL;
                while !tail.is_char_boundary(cut) {
                    cut += 1;
                }
                tail.drain(..cut);
            }
        }
    }
}

/// The reference's failure when Codex's app-server closes mid-turn: its
/// event stream ends, naming how the process exited (#39299).
fn codex_crashed(status: Option<std::process::ExitStatus>) -> ProviderFailure {
    tracing::warn!(?status, "Codex app-server exited during a turn");
    ProviderFailure::new(
        "unknown",
        format!(
            "The provider event stream closed unexpectedly: the provider process exited{}. {}",
            process_exit_status(status),
            "Check the server logs for the provider's output, then retry the turn."
        ),
    )
}

/// The reference's `processExitStatus`: the signal, else the code.
fn process_exit_status(status: Option<std::process::ExitStatus>) -> String {
    #[cfg(unix)]
    let signal = {
        use std::os::unix::process::ExitStatusExt;
        status.and_then(|s| s.signal()).and_then(|n| {
            Some(match n {
                1 => "SIGHUP",
                2 => "SIGINT",
                3 => "SIGQUIT",
                4 => "SIGILL",
                6 => "SIGABRT",
                9 => "SIGKILL",
                11 => "SIGSEGV",
                13 => "SIGPIPE",
                15 => "SIGTERM",
                _ => return None,
            })
        })
    };
    #[cfg(not(unix))]
    let signal: Option<&str> = None;
    match (signal, status.and_then(|s| s.code())) {
        (Some(signal), _) => format!(" after signal {signal}"),
        (None, Some(code)) => format!(" with code {code}"),
        _ => String::new(),
    }
}

/// The reference's failure when an ACP agent's process exits mid-turn: the
/// transport closed.
fn acp_crashed(status: Option<std::process::ExitStatus>) -> ProviderFailure {
    tracing::warn!(?status, "ACP agent exited during a turn");
    ProviderFailure::new(
        "provider_error",
        format!(
            "The provider event stream closed unexpectedly: the provider process exited{}. {}",
            process_exit_status(status),
            "Check the server logs for the provider's output, then retry the turn."
        ),
    )
}

/// The Claude Agent SDK's failure when Claude Code exits mid-turn.
fn claude_crashed(status: Option<std::process::ExitStatus>) -> ProviderFailure {
    let mut failure = ProviderFailure::new("transport_error", format!("{}.", claude_exit(status)));
    failure.code = Some("process_exited_nonzero".into());
    failure
}

/// How Claude Code exited, as the SDK words it.
fn claude_exit(status: Option<std::process::ExitStatus>) -> String {
    match status.and_then(|s| s.code()) {
        Some(code) => format!("Claude Code process exited with code {code}"),
        None => "Claude Code process exited unexpectedly".into(),
    }
}

/// Why Claude Code exited before it answered, read from its stderr.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClaudeStartupCause {
    /// The OS denied it a file or folder (EPERM).
    AccessDenied,
    /// It refuses `--dangerously-skip-permissions` (Full access) under root or sudo.
    RootBypassRefused,
    Unknown,
}

impl ClaudeStartupCause {
    pub(crate) fn from_stderr(stderr: &str) -> Self {
        if stderr.contains("cannot be used with root/sudo privileges") {
            Self::RootBypassRefused
        } else if stderr.contains("EPERM") || stderr.contains("Operation not permitted") {
            Self::AccessDenied
        } else {
            Self::Unknown
        }
    }

    fn guidance(self) -> &'static str {
        match self {
            Self::AccessDenied => "It was denied access to a file or folder (EPERM). On macOS, allow T3 Code under System Settings > Privacy & Security > Files and Folders, or move the project out of Desktop, Documents, or Downloads, then retry the turn.",
            Self::RootBypassRefused => "Claude Code refuses Full access when the server runs as root. Choose Approval required or Auto-accept edits for this thread, or, if this machine is a sandbox, set IS_SANDBOX=1 in the Claude provider's environment, then retry the turn.",
            Self::Unknown => "Check the server logs for the provider's output, then retry the turn.",
        }
    }
}

/// `ClaudeCodeStartupExitError` (upstream #39299): Claude Code exited before it
/// answered. The cause only picks the guidance (`providerProcessExitGuidance`).
fn claude_startup_exit(
    status: Option<std::process::ExitStatus>,
    cause: ClaudeStartupCause,
) -> ProviderFailure {
    let mut failure = ProviderFailure::new(
        "transport_error",
        format!(
            "{} before it started. {}",
            claude_exit(status),
            cause.guidance()
        ),
    );
    failure.code = Some("process_exited_nonzero".into());
    failure
}

/// The provider session a turn opening its provider process names, as the
/// projection names it (Codex's instance-wide one, else the thread's own,
/// named after the opening run).
fn provider_session_id(
    spec: &TurnSpec,
    provider: &crate::workspace::provider::ProviderTurn,
    opencode2: bool,
) -> String {
    crate::provider_projection::opened_session_id(
        &provider.driver,
        &provider.instance_id,
        &provider.app_thread_id,
        &spec.turn_id,
        opencode2,
    )
}

/// The program a driver runs by default, or the configured one.
fn program(binary_path: &str, default: &str) -> String {
    let trimmed = binary_path.trim();
    if trimmed.is_empty() {
        default.into()
    } else {
        trimmed.into()
    }
}

/// Resolves once the turn is cancelled: its cancel fired or was dropped, as
/// for command turns. Resolves only once; later calls never resolve.
async fn cancelled(cancel: &mut Option<oneshot::Receiver<()>>) {
    match cancel.as_mut() {
        Some(receiver) => {
            let _ = receiver.await;
            *cancel = None;
        }
        None => std::future::pending::<()>().await,
    }
}

/// The next answer to one of the turn's runtime requests; never resolves
/// once the channel closed.
async fn next_response(
    responses: &mut mpsc::UnboundedReceiver<crate::workspace::provider::RuntimeResponse>,
) -> crate::workspace::provider::RuntimeResponse {
    match responses.recv().await {
        Some(response) => response,
        None => std::future::pending().await,
    }
}

async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

#[cfg(all(test, unix))]
mod tests;

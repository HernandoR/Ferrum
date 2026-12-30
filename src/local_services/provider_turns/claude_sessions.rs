//! The Claude Code CLI a thread keeps running across its turns, as the
//! reference's provider session keeps its Claude query open: a later turn
//! (a delegated task's delivery too) is written to the running CLI rather
//! than to a new one, unless what the CLI was launched with changed (model,
//! mode, settings, the thread's MCP sign-in), which starts a new CLI that
//! resumes the session. Stop closes it, as the reference does; so do a
//! detach and server shutdown. An idle CLI closes after
//! [`IDLE_RELEASE_DELAY`].
//!
//! While no turn runs, the CLI's output is still read, as the reference's
//! query keeps reading it: what Claude writes on its own (a wake turn) is
//! kept, in order, for the thread's next turn to handle first, and a wake
//! that starts (`system/init`) or ends (`result`) is reported once
//! ([`ProviderWake`]) so a continuation run can show it
//! (`bufferWakeMessage` / `offerWakeContinuation` in the reference).
use super::Cli;
use crate::workspace::provider::{ProviderIdleEvent, ProviderWake, CLAUDE_AGENT};
use crate::workspace::ProviderEvent;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::sync::mpsc;

/// How long a CLI stays open after its last turn (the reference's idle
/// timeout).
pub(super) const IDLE_RELEASE_DELAY: Duration = Duration::from_secs(30 * 60);

/// How long a live control request to a kept CLI may take before its waiter is
/// answered as failed.
const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);

/// Each reported wake's token, so retiring a stale one leaves a newer alone.
static WAKE_TOKENS: AtomicU64 = AtomicU64::new(1);

/// Each live control channel's id, so a CLI that replaced another for the same
/// session is told apart from the one a sign-in started in.
static CONTROL_IDS: AtomicU64 = AtomicU64::new(1);

/// A workspace's running Claude CLIs, by native session id, the sessions
/// Claude Code said it no longer has, and the wakes the CLIs report while
/// idle.
pub(crate) struct Sessions {
    live: Mutex<HashMap<String, Live>>,
    missing: Mutex<HashSet<String>>,
    retained_context: Mutex<HashSet<String>>,
    wakes: mpsc::UnboundedSender<ProviderWake>,
    wake_receiver: Mutex<Option<mpsc::UnboundedReceiver<ProviderWake>>>,
    /// What idle CLIs report as it arrives (a background subagent's child answering).
    idle_events: mpsc::UnboundedSender<ProviderIdleEvent>,
    idle_receiver: Mutex<Option<mpsc::UnboundedReceiver<ProviderIdleEvent>>>,
    /// Where `mcpSignIn`'s control requests reach the CLI a session keeps,
    /// idle or in the middle of a turn: by native session id, its control
    /// channel, its id, and whose turn holds it now.
    controls: Mutex<HashMap<String, (u64, mpsc::UnboundedSender<Control>)>>,
    /// The live CLI each pending sign-in started in, by (session, server):
    /// its control channel's id.
    sign_ins: Mutex<HashMap<(String, String), u64>>,
    /// Servers a native session already announced needing a sign-in, by
    /// (session, app thread): cleared when the server connects or the
    /// session closes, so an idle release does not repeat the notice.
    announced_sign_ins: Mutex<HashMap<(String, String), HashSet<String>>>,
}

impl Default for Sessions {
    fn default() -> Self {
        let (wakes, receiver) = mpsc::unbounded_channel();
        let (idle_events, idle_receiver) = mpsc::unbounded_channel();
        Sessions {
            live: Mutex::default(),
            missing: Mutex::default(),
            retained_context: Mutex::default(),
            wakes,
            wake_receiver: Mutex::new(Some(receiver)),
            idle_events,
            idle_receiver: Mutex::new(Some(idle_receiver)),
            controls: Mutex::default(),
            sign_ins: Mutex::default(),
            announced_sign_ins: Mutex::default(),
        }
    }
}

struct Live {
    /// Reads the CLI while it is idle; told to stop, it hands the CLI back
    /// with what it read still to be handled, and the live control channel
    /// with the requests still waiting for the CLI's answer.
    reader: tokio::task::JoinHandle<(Cli, LiveControl)>,
    control: mpsc::UnboundedSender<Control>,
    /// What the CLI was launched with, but for its session and its model
    /// selection.
    launch: String,
    /// The model selection it runs (model, effort, settings), which a later
    /// turn can change without a new CLI.
    selection: serde_json::Value,
    idle: tokio::task::JoinHandle<()>,
}

/// One Claude session's live control channel (`mcpSignIn`): whoever reads the
/// CLI — a turn's drive loop, or the idle reader between turns — answers its
/// requests, and the requests still waiting for their `control_response`
/// cross the handover between the two, so a sign-in step is neither
/// interrupted by a turn starting nor lost when one ends.
pub(super) struct LiveControl {
    sender: mpsc::UnboundedSender<Control>,
    receiver: mpsc::UnboundedReceiver<Control>,
    /// Live control requests written to the CLI, by request id.
    pending: HashMap<String, tokio::sync::oneshot::Sender<Result<Value, ()>>>,
    next: u64,
    /// Which CLI this channel serves: a replacement CLI for the same session
    /// gets a new one, so a sign-in started in the old one is not completed in
    /// the new one.
    id: u64,
}

impl LiveControl {
    /// The next live control command for the CLI this channel serves: `None`
    /// once no sender is left.
    pub(super) async fn next(&mut self) -> Option<Control> {
        self.receiver.recv().await
    }

    /// Write the control request `request` to `cli` and keep `reply` for the
    /// `control_response` that answers it.
    pub(super) async fn request(
        &mut self,
        cli: &mut Cli,
        request: Value,
        reply: tokio::sync::oneshot::Sender<Result<Value, ()>>,
    ) {
        self.next += 1;
        let request_id = format!("t3-live-{}", self.next);
        let frame = serde_json::json!({"type": "control_request",
            "request_id": request_id, "request": request});
        if cli.write(&frame).await.is_ok() {
            self.pending.insert(request_id, reply);
        } else {
            let _ = reply.send(Err(()));
        }
    }

    /// The `control_response` a live control request waited for, answered to
    /// its waiter; false for any other message (or another request's response,
    /// which whoever sent it handles).
    pub(super) fn answer(&mut self, message: &Value) -> bool {
        if message["type"] != "control_response" {
            return false;
        }
        let response = &message["response"];
        let Some(reply) = self
            .pending
            .remove(response["request_id"].as_str().unwrap_or_default())
        else {
            return false;
        };
        let answer = if response["subtype"] == "success" {
            Ok(response.get("response").cloned().unwrap_or(Value::Null))
        } else {
            Err(())
        };
        let _ = reply.send(answer);
        true
    }
}

pub(super) enum Control {
    /// Stop reading and hand the CLI back.
    Stop,
    /// The continuation run reported for wake `token` ended without
    /// starting (`retireOfferedWake`): drop the wake it would have shown.
    Retire(u64),
    /// Answer a live control request (`mcpSignIn`): write this control request
    /// to the CLI and send back the response the CLI answers it with, so the
    /// running CLI serves what the reference's live query serves.
    Request {
        request: Value,
        reply: tokio::sync::oneshot::Sender<Result<Value, ()>>,
    },
}

/// Why a live control request was not answered.
pub(super) enum ControlError {
    /// No CLI holds the session: it was released or replaced, or it closed
    /// while the request was on its way.
    NotLive,
    /// The CLI refused the request, or did not answer it.
    Failed,
}

/// Whether the live CLI of a session is the one that began a sign-in.
pub(super) enum SignInOwner {
    /// No sign-in on record for that server in the session.
    Unrecorded,
    /// The live CLI is the one the sign-in started in.
    Same,
    /// A CLI replaced the one the sign-in started in, or the session closed.
    Replaced,
}

/// Where a session's wakes go: the app thread whose turns it runs.
pub(super) struct WakeRoute {
    pub(super) suggestion: Option<super::Suggestion>,
    pub app_thread_id: String,
}

impl Sessions {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Live>> {
        self.live.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Where wakes go, for other providers' idle work (a Codex subagent).
    pub(crate) fn wake_sender(&self) -> mpsc::UnboundedSender<ProviderWake> {
        self.wakes.clone()
    }

    /// The wakes idle CLIs report; taken once, by the host that opens
    /// their continuation runs.
    pub(crate) fn take_wakes(&self) -> Option<mpsc::UnboundedReceiver<ProviderWake>> {
        self.wake_receiver
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    /// Where idle events go, for other providers' idle work (a Codex subagent).
    pub(crate) fn idle_sender(&self) -> mpsc::UnboundedSender<ProviderIdleEvent> {
        self.idle_events.clone()
    }

    /// What idle CLIs report as it arrives; taken once, by the host that records it.
    pub(crate) fn take_idle_events(&self) -> Option<mpsc::UnboundedReceiver<ProviderIdleEvent>> {
        self.idle_receiver
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    /// Whether a running CLI holds `session` (which it may not have saved yet).
    pub(super) fn holds(&self, session: &str) -> bool {
        self.lock().contains_key(session)
    }

    // An interrupt or rewind closes the CLI here, but the adapter retains its query
    // context until the next resume. A transcript may not have landed yet.
    pub(super) fn retain_context(&self, id: &str) {
        self.retained_context
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.to_owned());
    }

    pub(super) fn take_retained_context(&self, id: &str) -> bool {
        self.retained_context
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id)
    }

    /// Remember that Claude Code could not find `session` to resume
    /// (the reference's `missingNativeThreads`).
    pub(super) fn mark_missing(&self, session: &str) {
        self.missing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(session.to_owned());
    }

    /// Whether Claude Code said it no longer has `session`.
    pub(super) fn is_missing(&self, session: &str) -> bool {
        self.missing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(session)
    }

    /// The running CLI of `session`, for a turn launched as `launch`: taken
    /// for the turn when it was launched the same way and still runs, else
    /// closed. Its live control channel comes with it, and with whatever a
    /// sign-in step was still waiting for.
    /// A turn with another model selection takes it too when the CLI can
    /// switch to that one (`canApplyClaudeSelectionLive`), with the selection
    /// it runs, for the turn to switch it.
    pub(super) async fn take(
        &self,
        session: &str,
        launch: &str,
        selection: &serde_json::Value,
    ) -> Option<(Cli, Option<serde_json::Value>, LiveControl)> {
        let live = self.lock().remove(session)?;
        live.idle.abort();
        let same = live.launch == launch;
        let running = live.selection.clone();
        let (mut cli, control) = live.hand_back().await?;
        if same && cli.alive() {
            if &running == selection {
                return Some((cli, None, control));
            }
            if can_apply_live(&running, selection) {
                return Some((cli, Some(running), control));
            }
        }
        cli.stop().await;
        // The turn starts another CLI for the session, which registers its own
        // control channel: this one's is gone with the CLI it served.
        self.unregister(session);
        None
    }

    /// Keep `cli` running for `session`'s next turn, reading what it writes
    /// meanwhile, and answer `mcpSignIn`'s control requests on it.
    pub(super) fn keep(
        self: &Arc<Self>,
        session: String,
        cli: Cli,
        launch: String,
        selection: serde_json::Value,
        route: WakeRoute,
        control: LiveControl,
    ) {
        let sessions: Weak<Self> = Arc::downgrade(self);
        let key = session.clone();
        let idle = tokio::spawn(async move {
            tokio::time::sleep(IDLE_RELEASE_DELAY).await;
            if let Some(sessions) = sessions.upgrade() {
                let live = sessions.lock().remove(&key);
                if let Some(live) = live {
                    sessions.unregister(&key);
                    if let Some((cli, _)) = live.hand_back().await {
                        cli.close().await;
                    }
                }
            }
        });
        let sender = control.sender.clone();
        self.controls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(session.clone(), (control.id, sender.clone()));
        let reporter = Reporter {
            wakes: self.wakes.clone(),
            idle_events: self.idle_events.clone(),
            route,
            session: session.clone(),
        };
        let reader = tokio::spawn(read_idle(cli, control, reporter));
        let previous = self.lock().insert(
            session,
            Live {
                reader,
                control: sender,
                launch,
                selection,
                idle,
            },
        );
        if let Some(previous) = previous {
            previous.idle.abort();
            tokio::spawn(previous.stop());
        }
    }

    /// A live control channel for `session`'s CLI, as it starts or resumes:
    /// `mcpSignIn` reaches it from here until the CLI closes.
    pub(super) fn control_channel(&self, session: Option<&str>) -> LiveControl {
        let (sender, receiver) = mpsc::unbounded_channel();
        let id = CONTROL_IDS.fetch_add(1, Ordering::Relaxed);
        if let Some(session) = session {
            self.controls
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(session.to_owned(), (id, sender.clone()));
        }
        LiveControl {
            sender,
            receiver,
            pending: HashMap::new(),
            next: 0,
            id,
        }
    }

    /// Forget `session`'s control channel: its CLI closed, so no request
    /// reaches it any more.
    pub(super) fn unregister(&self, session: &str) {
        self.controls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(session);
    }

    /// The continuation run reported for `session`'s wake `token` ended
    /// without starting: drop that wake, so a later one is reported.
    pub(crate) fn retire_wake(&self, session: &str, token: u64) {
        if let Some(live) = self.lock().get(session) {
            let _ = live.control.send(Control::Retire(token));
        }
    }

    /// Answer the Claude control request `request` on the CLI of `session`,
    /// whether that CLI sits idle or runs a turn, as the reference asks its
    /// live query (`mcp_status`, `mcp_authenticate`, `mcp_oauth_callback_url`,
    /// `mcp_reconnect`).
    pub(super) async fn control(
        &self,
        session: &str,
        request: serde_json::Value,
    ) -> Result<serde_json::Value, ControlError> {
        let sender = self
            .controls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(session)
            .map(|(_, sender)| sender.clone());
        let Some(sender) = sender else {
            return Err(ControlError::NotLive);
        };
        let (reply, answer) = tokio::sync::oneshot::channel();
        if sender.send(Control::Request { request, reply }).is_err() {
            // The channel's reader is gone: the CLI closed.
            self.unregister(session);
            return Err(ControlError::NotLive);
        }
        match tokio::time::timeout(CONTROL_TIMEOUT, answer).await {
            Ok(Ok(Ok(response))) => Ok(response),
            // The CLI refused, did not answer in time, or ended with the
            // request still waiting.
            Ok(Ok(Err(()))) | Err(_) => Err(ControlError::Failed),
            // Answer dropped: the CLI closed while the request was on its way.
            Ok(Err(_)) => Err(ControlError::NotLive),
        }
    }

    /// Remember that `session`'s live CLI began `server`'s sign-in, so a
    /// completion only reaches that CLI.
    pub(super) fn began_sign_in(&self, session: &str, server: &str) {
        let id = self
            .controls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(session)
            .map(|(id, _)| *id);
        let mut sign_ins = self.sign_ins.lock().unwrap_or_else(|e| e.into_inner());
        match id {
            Some(id) => {
                sign_ins.insert((session.to_owned(), server.to_owned()), id);
            }
            None => {
                sign_ins.remove(&(session.to_owned(), server.to_owned()));
            }
        }
    }

    /// Whether the live CLI of `session` is the one that began `server`'s
    /// sign-in.
    pub(super) fn sign_in_owner(&self, session: &str, server: &str) -> SignInOwner {
        let began = self
            .sign_ins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(session.to_owned(), server.to_owned()))
            .copied();
        let Some(began) = began else {
            return SignInOwner::Unrecorded;
        };
        let current = self
            .controls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(session)
            .map(|(id, _)| *id);
        if current == Some(began) {
            SignInOwner::Same
        } else {
            SignInOwner::Replaced
        }
    }

    /// Forget `server`'s sign-in `session`'s CLI began: it finished, or the CLI
    /// that began it is gone.
    pub(super) fn forget_sign_in(&self, session: &str, server: &str) {
        self.sign_ins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(session.to_owned(), server.to_owned()));
    }

    /// Claims the one native-adapter sign-in notice for `server` in this
    /// session; false when it was already announced.
    pub(super) fn claim_mcp_sign_in_notice(
        &self,
        app_thread_id: &str,
        native_thread_id: &str,
        server: &str,
    ) -> bool {
        self.announced_sign_ins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry((native_thread_id.to_owned(), app_thread_id.to_owned()))
            .or_default()
            .insert(server.to_owned())
    }

    /// Forgets a sign-in notice once the server connected.
    pub(super) fn clear_mcp_sign_in_notice(
        &self,
        app_thread_id: &str,
        native_thread_id: &str,
        server: &str,
    ) {
        let key = (native_thread_id.to_owned(), app_thread_id.to_owned());
        let mut announced = self
            .announced_sign_ins
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(servers) = announced.get_mut(&key) {
            servers.remove(server);
            if servers.is_empty() {
                announced.remove(&key);
            }
        }
    }

    fn clear_session_sign_in_notices(&self, session: &str) {
        self.announced_sign_ins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(native, _), _| native != session);
    }

    /// Close `session`'s CLI, if it runs (a detach).
    pub(crate) fn close(&self, session: &str) {
        // Stopping the reader is asynchronous. Detach the route first so
        // a new sign-in cannot reach a CLI that is already closing.
        self.unregister(session);
        self.clear_session_sign_in_notices(session);
        self.take_retained_context(session);
        if let Some(live) = self.lock().remove(session) {
            live.idle.abort();
            tokio::spawn(live.stop());
        }
    }

    /// A rollback closes the old process but keeps its session for a cursor resume.
    pub(super) fn rewind(&self, session: &str) {
        if let Some(live) = self.lock().remove(session) {
            self.retain_context(session);
            live.idle.abort();
            self.unregister(session);
            tokio::spawn(live.stop());
        }
    }

    /// Close every CLI (the server is shutting down).
    pub(crate) async fn shutdown(&self) {
        let all: Vec<Live> = self.lock().drain().map(|(_, live)| live).collect();
        self.controls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.sign_ins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.announced_sign_ins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        for live in all {
            live.idle.abort();
            live.stop().await;
        }
    }
}

impl Live {
    async fn hand_back(self) -> Option<(Cli, LiveControl)> {
        let _ = self.control.send(Control::Stop);
        self.reader.await.ok()
    }

    async fn stop(self) {
        if let Some((cli, _)) = self.hand_back().await {
            cli.stop().await;
        }
    }
}

/// Reports an idle session's wakes.
struct Reporter {
    wakes: mpsc::UnboundedSender<ProviderWake>,
    idle_events: mpsc::UnboundedSender<ProviderIdleEvent>,
    route: WakeRoute,
    session: String,
}

impl Reporter {
    /// Report what the idle CLI changed, for the thread's latest run.
    fn record(&self, event: ProviderEvent) {
        let _ = self.idle_events.send(ProviderIdleEvent {
            app_thread_id: self.route.app_thread_id.clone(),
            event,
        });
    }

    /// Report a wake, with what ended in the background since the last one; its
    /// token, once reported.
    fn report(&self, cli: &mut Cli) -> Option<u64> {
        let token = WAKE_TOKENS.fetch_add(1, Ordering::Relaxed);
        let (detail, notification) = cli.background.take_wake();
        self.wakes
            .send(ProviderWake {
                driver: CLAUDE_AGENT.into(),
                app_thread_id: self.route.app_thread_id.clone(),
                native_thread_id: self.session.clone(),
                token,
                detail,
                notification,
                delivery: None,
            })
            .ok()?;
        Some(token)
    }
}

/// Whether a running CLI can switch from the `live` model selection to
/// `next` (`canApplyClaudeSelectionLive`): thinking is set at launch, and an
/// effort the CLI was given cannot be taken back.
fn can_apply_live(live: &serde_json::Value, next: &serde_json::Value) -> bool {
    live["settings"]["alwaysThinkingEnabled"] == next["settings"]["alwaysThinkingEnabled"]
        && (!next["effort"].is_null() || live["effort"].is_null())
}

/// Whether a line Claude wrote while idle starts a turn of its own
/// (`system/init`, `isClaudeTurnStartMessage`) or ends one (a `result`,
/// but not the empty success a task notification can append).
pub(super) fn wake_boundary(line: &str) -> bool {
    let Ok(message) = serde_json::from_str::<Value>(line) else {
        return false;
    };
    match message["type"].as_str() {
        Some("system") => message["subtype"] == "init",
        Some("result") => !empty_task_notification_success(&message),
        _ => false,
    }
}

/// `isClaudeEmptyTaskNotificationSuccess`: the result Claude appends after
/// a task notification that started no turn.
fn empty_task_notification_success(message: &Value) -> bool {
    message["type"] == "result"
        && message["origin"]["kind"] == "task-notification"
        && message["subtype"] == "success"
        && message["is_error"] != true
        && message["num_turns"] == 0
        && message["result"].as_str().is_none_or(str::is_empty)
}

/// Read the idle CLI until it is taken back. A background subagent's own messages are recorded
/// as they arrive; what else it writes stays buffered, in order, for the next turn; the first
/// wake boundary reports a wake, and no other is reported until that one is taken or retired.
/// Live control requests (`mcpSignIn`) are written to the CLI and answered by
/// the `control_response` they get, which stays out of the buffer.
async fn read_idle(
    mut cli: Cli,
    mut control: LiveControl,
    reporter: Reporter,
) -> (Cli, LiveControl) {
    // The token of the wake reported and not yet retired. A wake whose
    // lines the previous turn buffered before handing the CLI back is
    // reported now, as if the idle reader had read it itself.
    let mut reported: Option<u64> = if cli.buffered_lines().any(wake_boundary) {
        reporter.report(&mut cli)
    } else {
        None
    };
    let mut open = true;
    loop {
        tokio::select! {
            command = control.receiver.recv() => match command {
                // Handed back for a turn, which answers what is still waiting.
                Some(Control::Stop) | None => return (cli, control),
                Some(Control::Retire(token)) if reported == Some(token) => {
                    cli.drop_buffered_wake();
                    reported = None;
                    if cli.buffered_lines().any(wake_boundary) {
                        reported = reporter.report(&mut cli);
                    }
                }
                Some(Control::Retire(_)) => {}
                Some(Control::Request { request, reply }) => {
                    control.request(&mut cli, request, reply).await;
                }
            },
            line = cli.read_line(), if open => match line {
                Some(line) => {
                    let boundary = wake_boundary(&line);
                    let message = serde_json::from_str::<Value>(&line).ok();
                    if let Some(message) = &message {
                        if message["type"] == "prompt_suggestion" {
                            if reported.is_none() {
                                if let Some(event) = reporter.route.suggestion.as_ref().and_then(|s| s.event(&message["suggestion"])) {
                                    reporter.record(event);
                                }
                            }
                            continue;
                        }
                        if control.answer(message) {
                            continue;
                        }
                        cli.background.observe_idle(message);
                        // A background subagent's own message is recorded as it arrives, as
                        // the reference's adapter routes it, not kept for the wake turn.
                        if let Some(mut items) =
                            super::claude::child_items(&mut cli.subagents, message, true)
                        {
                            // The child's own records first, then its subagent, as the
                            // reference writes the child's message before its parent's row.
                            items.sort_by_key(|item| !item.fields.contains_key("subagentChild"));
                            for item in items {
                                reporter.record(ProviderEvent::TurnItem { item });
                            }
                            continue;
                        }
                    }
                    cli.buffer_line(line);
                    if boundary && reported.is_none() {
                        reported = reporter.report(&mut cli);
                    }
                }
                None => open = false,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_running_cli_takes_another_model_or_effort_but_not_thinking_or_a_dropped_effort() {
        let live = json!({"model": "claude-opus-5-5", "effort": "medium", "settings": {"fastMode": false}});
        let sonnet = json!({"model": "claude-sonnet-5-5", "effort": "high", "settings": {}});
        assert!(can_apply_live(&live, &sonnet));
        let thinking = json!({"model": "claude-opus-5-5", "effort": "medium",
            "settings": {"alwaysThinkingEnabled": true}});
        assert!(!can_apply_live(&live, &thinking));
        let no_effort = json!({"model": "claude-haiku-5-5", "effort": null, "settings": {}});
        assert!(!can_apply_live(&live, &no_effort));
        assert!(can_apply_live(&no_effort, &sonnet));
    }

    #[test]
    fn detach_revokes_the_route_before_the_cli_reader_exits() {
        let sessions = Sessions::default();
        let closing = sessions.control_channel(Some("closing"));
        let other = sessions.control_channel(Some("other"));

        sessions.close("closing");
        let routes = sessions.controls.lock().unwrap();
        assert!(!routes.contains_key("closing"));
        assert_eq!(routes["other"].0, other.id);
        assert!(
            !closing.sender.is_closed(),
            "the reader is deliberately still live"
        );
    }

    #[test]
    fn sign_in_notices_are_scoped_to_the_session_and_cleared() {
        let sessions = Sessions::default();
        let thread = "thread:notices";
        let native = "native:notices";
        assert!(sessions.claim_mcp_sign_in_notice(thread, native, "linear"));
        assert!(!sessions.claim_mcp_sign_in_notice(thread, native, "linear"));
        assert!(sessions.claim_mcp_sign_in_notice(thread, native, "docs"));
        sessions.clear_mcp_sign_in_notice(thread, native, "linear");
        assert!(sessions.claim_mcp_sign_in_notice(thread, native, "linear"));
        assert!(sessions.claim_mcp_sign_in_notice(thread, "native:other", "linear"));
        sessions.close(native);
        assert!(sessions.claim_mcp_sign_in_notice(thread, native, "linear"));
        assert!(sessions.claim_mcp_sign_in_notice(thread, native, "docs"));
    }

    #[test]
    fn a_wake_starts_with_init_and_ends_with_a_result() {
        assert!(wake_boundary(r#"{"type":"system","subtype":"init"}"#));
        assert!(wake_boundary(
            r#"{"type":"result","subtype":"success","num_turns":1,"result":"Hi."}"#
        ));
        assert!(!wake_boundary(
            r#"{"type":"result","subtype":"success","num_turns":0,"result":"","origin":{"kind":"task-notification"}}"#
        ));
        // Only a task notification's empty success ends no turn.
        assert!(wake_boundary(
            r#"{"type":"result","subtype":"success","num_turns":0,"result":""}"#
        ));
        assert!(!wake_boundary(r#"{"type":"assistant","message":{}}"#));
        assert!(!wake_boundary(r#"{"type":"system","subtype":"status"}"#));
        assert!(!wake_boundary("not json"));
    }
}

//! The Codex app-server a provider instance shares across its threads, as
//! the reference's provider session for an instance keeps one
//! (`provider-session:provider-instance:<id>:shared`).
//!
//! The process starts with the instance's first turn and is initialized
//! once. Each turn talks to it through a [`Conn`]: replies come back by
//! request id, and notifications and requests by the native thread the
//! turn started or resumed. A thread stays loaded after its turn, so the
//! next turn with the same model and runtime policy skips `thread/resume`;
//! it is unloaded (`thread/unsubscribe`) once idle for
//! [`THREAD_UNLOAD_DELAY`], and the process stops once no turn has run for
//! [`IDLE_RELEASE_DELAY`]. A settings change takes effect when the next
//! process starts, as in the reference.
use super::super::provider_event_log::{Direction, Protocol, ProtocolLog, ProviderEventLog};
use crate::workspace::provider::ProviderTurn;
use crate::workspace::TurnSpec;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, watch};

/// How long an idle thread stays loaded (the reference's idle timeout).
pub(super) const THREAD_UNLOAD_DELAY: Duration = Duration::from_secs(30 * 60);
/// How long the process outlives its last turn.
pub(super) const IDLE_RELEASE_DELAY: Duration = Duration::from_secs(30 * 60);
/// How long an unload waits for the thread's turn to end.
const UNLOAD_WAIT: Duration = Duration::from_secs(15);
/// How long a request that is no turn's waits for the app-server's reply.
const LIVE_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How long `mcpSignIn.complete` waits for Codex's verdict after the browser
/// reached the callback address, and after it did not (the reference's 30 and
/// 2 seconds).
const SIGN_IN_DELIVERED_TIMEOUT: Duration = Duration::from_secs(30);
const SIGN_IN_NOT_DELIVERED_TIMEOUT: Duration = Duration::from_secs(2);
/// How long the callback request may take.
const CALLBACK_TIMEOUT: Duration = Duration::from_secs(10);

/// A host's shared app-servers, by provider instance: one per workspace,
/// as the reference's provider sessions belong to its server.
#[derive(Default)]
pub(crate) struct Registry(
    Mutex<HashMap<String, Arc<AppServer>>>,
    /// Where a subagent that ends after its parent's turn sends its wake.
    std::sync::OnceLock<mpsc::UnboundedSender<crate::workspace::provider::ProviderWake>>,
    /// Where what such a subagent does meanwhile goes, as it arrives.
    std::sync::OnceLock<mpsc::UnboundedSender<crate::workspace::provider::ProviderIdleEvent>>,
);

impl Registry {
    /// Let existing turns finish on their own connection. A subsequent
    /// acquire must start a new process with the current CLI account.
    pub(super) fn retire(&self, instance: &str) {
        if let Some(server) = self.with(|all| all.remove(instance)) {
            if server.lock_routes().sessions.is_empty() {
                server.kill();
            }
        }
    }

    /// The channel wakes go to (the workspace's provider wakes).
    pub(crate) fn share_wakes(
        &self,
        wakes: mpsc::UnboundedSender<crate::workspace::provider::ProviderWake>,
    ) {
        let _ = self.1.set(wakes);
    }

    /// The channel what an idle parent's subagents do goes to (the workspace's idle events).
    pub(crate) fn share_idle_events(
        &self,
        events: mpsc::UnboundedSender<crate::workspace::provider::ProviderIdleEvent>,
    ) {
        let _ = self.2.set(events);
    }

    fn with<T>(&self, f: impl FnOnce(&mut HashMap<String, Arc<AppServer>>) -> T) -> T {
        f(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

#[derive(Default)]
struct Routes {
    /// Each open turn's channel, and the native thread it is bound to.
    sessions: HashMap<u64, (mpsc::UnboundedSender<String>, Option<String>)>,
    /// Requests waiting for their reply: the turn that sent them, and the
    /// method.
    replies: HashMap<u64, (u64, String)>,
    /// The native threads of the subagents a turn's agent started, and that turn: what Codex
    /// sends about a child reaches its parent's turn.
    children: HashMap<String, u64>,
    /// Children still running after their parent's turn ended, by native thread: what Codex
    /// sends about them, held for the parent's next turn.
    orphans: HashMap<String, Orphan>,
    /// The subagents of an ended turn whose children still run, by the parent's native
    /// thread, for its next turn.
    carried: HashMap<String, super::codex_subagents::Subagents>,
}

/// A child still running after its parent's turn ended.
struct Orphan {
    /// The parent's app thread and native thread.
    app_thread: String,
    parent: String,
    /// What Codex sent about the child since, in order.
    buffered: Vec<String>,
    /// The child's last final answer.
    answer: Option<String>,
}

static CODEX_WAKE_TOKENS: AtomicU64 = AtomicU64::new(1);

/// The native child threads a frame starts: a `subAgentActivity` that starts, or a
/// `spawnAgent` call's receivers.
fn started_children(message: &Value) -> Vec<String> {
    if !matches!(
        message["method"].as_str(),
        Some("item/started" | "item/completed")
    ) {
        return Vec::new();
    }
    let item = &message["params"]["item"];
    match item["type"].as_str() {
        Some("subAgentActivity") if item["kind"] == "started" => item["agentThreadId"]
            .as_str()
            .map(|id| vec![id.to_owned()])
            .unwrap_or_default(),
        Some("collabAgentToolCall") if item["tool"] == "spawnAgent" => item["receiverThreadIds"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|id| id.as_str().map(str::to_owned))
            .collect(),
        _ => Vec::new(),
    }
}

/// `makeCodexProtocolThreadRouter`: the T3 thread each frame belongs to, for
/// the provider event log. A request names it in its config or by its native
/// thread, a reply follows its request, and a frame tied to no thread (such
/// as `initialize`) goes to the global log.
#[derive(Default)]
struct ThreadRouter {
    by_native: HashMap<String, String>,
    by_request: HashMap<String, String>,
}

impl ThreadRouter {
    fn route(&mut self, direction: Direction, frame: &Value) -> Option<String> {
        let id = &frame["id"];
        let request = frame["method"].is_string();
        let key = (id.is_string() || id.is_number()).then(|| {
            let side = if request == (direction == Direction::Outgoing) {
                "client"
            } else {
                "server"
            };
            let id = id.as_str().map_or_else(|| id.to_string(), str::to_owned);
            format!("{side}:{id}")
        });
        if !request {
            let thread = self.by_request.remove(&key?);
            if let (Some(thread), Some(native)) =
                (&thread, frame["result"]["thread"]["id"].as_str())
            {
                self.by_native.insert(native.to_owned(), thread.clone());
            }
            return thread;
        }
        let params = &frame["params"];
        let configured = params["config"]["shell_environment_policy.set.T3CODE_THREAD_ID"].as_str();
        let native = params["threadId"]
            .as_str()
            .or(params["thread"]["id"].as_str());
        let mut thread = match configured {
            Some(configured) => Some(configured.to_owned()),
            None => native.and_then(|native| self.by_native.get(native).cloned()),
        };
        if let (None, Some(native)) = (&thread, native) {
            // A subagent's thread belongs to its parent's.
            thread = params["thread"]["source"]["subAgent"]["thread_spawn"]["parent_thread_id"]
                .as_str()
                .and_then(|parent| self.by_native.get(parent).cloned());
            if let Some(thread) = &thread {
                self.by_native.insert(native.to_owned(), thread.clone());
            }
        }
        if let (Some(thread), Some(key)) = (&thread, key) {
            self.by_request.insert(key, thread.clone());
        }
        thread
    }
}

pub(crate) struct AppServer {
    key: String,
    registry: std::sync::Weak<Registry>,
    stdin: tokio::sync::Mutex<Option<tokio::process::ChildStdin>>,
    next_id: AtomicU64,
    next_session: AtomicU64,
    routes: Mutex<Routes>,
    /// None until initialized, then the shared app-server’s MCP refresh support.
    pub(super) initialized: tokio::sync::Mutex<Option<bool>>,
    /// Each loaded native thread's load key (thread, model, runtime policy).
    loaded: Mutex<HashMap<String, String>>,
    timers: Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
    idle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    exited: watch::Receiver<Option<Option<std::process::ExitStatus>>>,
    #[cfg_attr(not(unix), allow(dead_code))]
    pid: Option<u32>,
    _agent: Option<crate::host_resources::Agent>,
    /// Where the frames to and from the process are recorded, and the
    /// thread each belongs to.
    log: Option<(ProtocolLog, Mutex<ThreadRouter>)>,
    /// Sign-ins Codex started for its MCP servers (`mcpSignIn`), by server
    /// name: one start per server, as the reference keeps them.
    mcp_sign_ins: Mutex<HashMap<String, Arc<McpSignIn>>>,
    /// MCP startup failures this app-server's threads already showed, by
    /// (native thread, server): the last message, so a repeated resume does
    /// not repeat the notice.
    shown_mcp_startup: Mutex<HashMap<(String, String), String>>,
}

/// A sign-in Codex started for one of its MCP servers: the address it said
/// the browser returns to, the state it issued, and its verdict
/// (`mcpServer/oauthLogin/completed`) once it reports one.
struct McpSignIn {
    redirect_uri: String,
    state: String,
    succeeded: watch::Sender<Option<bool>>,
}

/// One turn's line to the shared app-server.
pub(super) struct Conn {
    pub(super) server: Arc<AppServer>,
    session: u64,
    lines: mpsc::UnboundedReceiver<String>,
}

/// The shared app-server of the turn's instance, started if it has none.
pub(super) fn acquire(
    registry: &Arc<Registry>,
    spec: &TurnSpec,
    provider: &ProviderTurn,
    log: &ProviderEventLog,
) -> std::io::Result<Conn> {
    // The reference shares by instance. A turn naming none (a test's)
    // shares only with turns launched the same way.
    let key = if provider.instance_id.is_empty() {
        json!({"binary": provider.binary_path, "args": provider.launch_args,
            "home": provider.home_path, "env": spec.env})
        .to_string()
    } else {
        provider.instance_id.clone()
    };
    let server = registry.with(|all| -> std::io::Result<Arc<AppServer>> {
        if let Some(server) = all.get(&key).filter(|s| s.exited.borrow().is_none()) {
            return Ok(server.clone());
        }
        let server = AppServer::spawn(registry, &key, spec, provider, log)?;
        all.insert(key.clone(), server.clone());
        Ok(server)
    })?;
    if let Some(idle) = server.idle.lock().unwrap_or_else(|e| e.into_inner()).take() {
        idle.abort();
    }
    let session = server.next_session.fetch_add(1, Ordering::SeqCst);
    let (tx, lines) = mpsc::unbounded_channel();
    server
        .routes
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .sessions
        .insert(session, (tx, None));
    Ok(Conn {
        server,
        session,
        lines,
    })
}

impl AppServer {
    fn spawn(
        registry: &Arc<Registry>,
        key: &str,
        spec: &TurnSpec,
        provider: &ProviderTurn,
        log: &ProviderEventLog,
    ) -> std::io::Result<Arc<Self>> {
        let program = super::program(&provider.binary_path, "codex");
        let mut args = vec![
            "app-server".to_string(),
            "-c".into(),
            "thread_unload_delay_secs=0".into(),
        ];
        args.extend(provider.launch_args.iter().cloned());
        let mut command = crate::login_shell::tokio_command(&program);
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
        if !provider.home_path.trim().is_empty() {
            command.env("CODEX_HOME", &provider.home_path);
        }
        // Codex names the client in its requests, as for the reference.
        command.env("CODEX_INTERNAL_ORIGINATOR_OVERRIDE", "T3 Code");
        for (name, value) in &spec.env {
            command.env(name, value);
        }
        #[cfg(unix)]
        command.process_group(0);
        let mut child = command
            .args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().expect("stdout is piped");
        if let Some(stderr) = child.stderr.take() {
            tokio::spawn(super::log_stderr(program.clone(), stderr, Arc::default()));
        }
        let (exit_tx, exited) = watch::channel(None);
        let server = Arc::new(Self {
            key: key.to_owned(),
            registry: Arc::downgrade(registry),
            stdin: tokio::sync::Mutex::new(stdin),
            next_id: AtomicU64::new(1),
            next_session: AtomicU64::new(1),
            routes: Mutex::default(),
            initialized: tokio::sync::Mutex::new(None),
            loaded: Mutex::default(),
            timers: Mutex::default(),
            idle: Mutex::default(),
            exited,
            pid: child.id(),
            _agent: log.track(child.id(), &provider.driver, None),
            // The instance's shared provider session.
            log: log
                .protocol(
                    Protocol::Codex {
                        session: super::provider_session_id(spec, provider, false),
                    },
                    None,
                )
                .map(|log| (log, Mutex::default())),
            mcp_sign_ins: Mutex::default(),
            shown_mcp_startup: Mutex::default(),
        });
        let reader = Arc::downgrade(&server);
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let Some(server) = reader.upgrade() else {
                    break;
                };
                if !line.trim().is_empty() {
                    server.route(line);
                }
            }
            let status = tokio::time::timeout(Duration::from_secs(2), child.wait())
                .await
                .ok()
                .and_then(Result::ok);
            if status.is_none() {
                let _ = child.kill().await;
            }
            let _ = exit_tx.send(Some(status));
            if let Some(server) = reader.upgrade() {
                server.closed();
            }
        });
        Ok(server)
    }

    fn lock_routes(&self) -> std::sync::MutexGuard<'_, Routes> {
        self.routes.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Send a line from the app-server to the turn it belongs to.
    fn route(&self, line: String) {
        let message = serde_json::from_str::<Value>(&line).ok();
        self.log_frame(Direction::Incoming, &line, message.as_ref());
        let Some(message) = message else {
            return;
        };
        // Codex's verdict on a sign-in it started: the start that waits for it
        // takes it, and no turn sees it.
        if message["method"] == "mcpServer/oauthLogin/completed" {
            self.finish_mcp_sign_in(&message["params"]);
            return;
        }
        let mut routes = self.lock_routes();
        if message.get("method").is_none() {
            let Some((session, method)) = message["id"]
                .as_u64()
                .and_then(|id| routes.replies.remove(&id))
            else {
                return;
            };
            // The turn's thread, bound as Codex names it, so what Codex
            // sends about it next reaches the turn.
            // Only its first: a resume that reads a subagent's thread does not take the
            // turn's own notifications away from it.
            if method == "thread/start" || method == "thread/resume" {
                if let Some(thread) = message["result"]["thread"]["id"].as_str() {
                    if let Some(entry) = routes.sessions.get_mut(&session) {
                        entry.1.get_or_insert_with(|| thread.to_owned());
                    }
                }
            }
            if let Some((tx, _)) = routes.sessions.get(&session) {
                let _ = tx.send(line);
            }
            return;
        }
        let params = &message["params"];
        let thread = params["threadId"]
            .as_str()
            .or(params["thread"]["id"].as_str())
            .or(params["conversationId"].as_str());
        match thread {
            Some(thread) => {
                let session = routes
                    .sessions
                    .iter()
                    .find(|(_, (_, bound))| bound.as_deref() == Some(thread))
                    .map(|(session, _)| *session)
                    .or_else(|| routes.children.get(thread).copied());
                if session.is_none() && routes.orphans.contains_key(thread) {
                    let thread = thread.to_owned();
                    let mut idle = Vec::new();
                    let wake =
                        self.hold_orphan_line(&mut routes, &thread, line, &message, &mut idle);
                    drop(routes);
                    self.send_idle(idle);
                    self.send_wake(wake);
                    return;
                }
                if let Some(session) = session {
                    // A child it starts is followed from the next frame on.
                    for child in started_children(&message) {
                        routes.children.insert(child, session);
                    }
                    if let Some((tx, _)) = routes.sessions.get(&session) {
                        let _ = tx.send(line);
                    }
                }
            }
            // Account-wide news (rate limits) goes to every turn.
            None => {
                for (tx, _) in routes.sessions.values() {
                    let _ = tx.send(line.clone());
                }
            }
        }
    }

    /// A frame about a child whose parent's turn ended. Its items are handled as they arrive,
    /// as the reference's adapter follows the child (`idle`: what they change, on the parent's
    /// thread); anything else is held for the parent's next turn, and the child's turn ending
    /// (completed or failed) is the wake it starts on the parent.
    fn hold_orphan_line(
        &self,
        routes: &mut Routes,
        thread: &str,
        line: String,
        message: &Value,
        idle: &mut Vec<crate::workspace::provider::ProviderIdleEvent>,
    ) -> Option<crate::workspace::provider::ProviderWake> {
        let Routes {
            orphans, carried, ..
        } = routes;
        let orphan = orphans.get_mut(thread)?;
        let params = &message["params"];
        let method = message["method"].as_str();
        let subagents = carried.get_mut(&orphan.parent);
        match (method, subagents) {
            (
                Some(method @ ("item/started" | "item/completed" | "turn/completed")),
                Some(subagents),
            ) if subagents.follows(thread) => {
                let (item, changed) = if method == "turn/completed" {
                    let (marker, changed) =
                        super::codex::child_turn(subagents, thread, false, &params["turn"]);
                    (Some(marker), changed.into_iter().collect())
                } else {
                    super::codex::child_item(subagents, thread, method == "item/completed", params)
                };
                // The parent's subagent first, as the reference reports the child's progress
                // before it writes the child's item.
                for item in changed.into_iter().chain(item) {
                    idle.push(crate::workspace::provider::ProviderIdleEvent {
                        app_thread_id: orphan.app_thread.clone(),
                        event: crate::workspace::ProviderEvent::TurnItem { item },
                    });
                }
            }
            _ => orphan.buffered.push(line),
        }
        match method {
            Some("item/completed")
                if params["item"]["type"] == "agentMessage"
                    && matches!(
                        params["item"]["phase"].as_str(),
                        Some("final_answer" | "finalAnswer")
                    ) =>
            {
                orphan.answer = params["item"]["text"].as_str().map(str::to_owned);
                None
            }
            Some("turn/completed") => {
                let status = match params["turn"]["status"].as_str() {
                    Some("completed") => "completed",
                    Some("interrupted") => "interrupted",
                    _ => "failed",
                };
                let (app_thread, parent, answer) = (
                    orphan.app_thread.clone(),
                    orphan.parent.clone(),
                    orphan.answer.clone(),
                );
                let (detail, notification) =
                    carried
                        .get(&parent)?
                        .wake(thread, status, answer.as_deref())?;
                Some(crate::workspace::provider::ProviderWake {
                    driver: crate::workspace::provider::CODEX.into(),
                    app_thread_id: app_thread,
                    native_thread_id: parent,
                    token: CODEX_WAKE_TOKENS.fetch_add(1, Ordering::Relaxed),
                    detail: Some(detail),
                    notification: Some(notification),
                    delivery: Some("message_text".into()),
                })
            }
            _ => None,
        }
    }

    fn send_idle(&self, events: Vec<crate::workspace::provider::ProviderIdleEvent>) {
        let Some(registry) = self.registry.upgrade() else {
            return;
        };
        if let Some(sender) = registry.2.get() {
            for event in events {
                let _ = sender.send(event);
            }
        }
    }

    fn send_wake(&self, wake: Option<crate::workspace::provider::ProviderWake>) {
        let (Some(wake), Some(registry)) = (wake, self.registry.upgrade()) else {
            return;
        };
        if let Some(wakes) = registry.1.get() {
            let _ = wakes.send(wake);
        }
    }

    /// Claims a Codex MCP startup failure notice; false when this native
    /// thread already showed the same message.
    pub(super) fn claim_mcp_startup_notice(
        &self,
        native_thread: &str,
        server: &str,
        message: &str,
    ) -> bool {
        const MAX_SHOWN: usize = 1024;
        let key = (native_thread.to_owned(), server.to_owned());
        let mut shown = self
            .shown_mcp_startup
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if shown.get(&key).is_some_and(|previous| previous == message) {
            return false;
        }
        if shown.len() >= MAX_SHOWN {
            if let Some(oldest) = shown.keys().next().cloned() {
                shown.remove(&oldest);
            }
        }
        shown.insert(key, message.to_owned());
        true
    }

    /// Forgets a server's startup failure once it started.
    pub(super) fn clear_mcp_startup_notice(&self, native_thread: &str, server: &str) {
        self.shown_mcp_startup
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(native_thread.to_owned(), server.to_owned()));
    }

    /// Codex reported a server's sign-in finished (`mcpServer/oauthLogin/completed`):
    /// the request waiting on it gets its verdict. A server no start on this
    /// app-server named is ignored, as the reference's adapter ignores it.
    fn finish_mcp_sign_in(&self, params: &Value) {
        let Some(name) = params["name"].as_str() else {
            return;
        };
        let sign_ins = self.mcp_sign_ins.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(sign_in) = sign_ins.get(name) {
            let _ = sign_in
                .succeeded
                .send(Some(params["success"].as_bool().unwrap_or(false)));
        }
    }

    /// Sample after the turn finishes on a separate request channel. Waiting
    /// on the old turn's channel would consume a child's completion instead
    /// of waking its parent, and older servers may never answer a sample.
    pub(super) fn sample_prompt(
        self: &Arc<Self>,
        app_thread_id: String,
        thread: String,
        turn: String,
        route: super::Suggestion,
    ) {
        let server = Arc::clone(self);
        tokio::spawn(async move {
            let params = json!({
                "threadId": thread,
                "expectedTurnId": turn,
                "turnTrigger": "automation",
                "effort": "low",
                "prompt": "Predict the next message the user will send in this conversation. Reply with only that message, written as the user would type it, in under 20 words. Do not use tools. If there is no clear next step, reply with nothing."
            });
            let Ok(Ok(response)) = tokio::time::timeout(
                Duration::from_secs(3),
                server.request("thread/sample", params),
            )
            .await
            else {
                return;
            };
            if let Some(event) = route.event(&response["text"]) {
                server.send_idle(vec![crate::workspace::provider::ProviderIdleEvent {
                    app_thread_id,
                    event,
                }]);
            }
        });
    }

    /// Send a request to the app-server that is no turn's (the reference's
    /// shared `client.request`) and wait for its reply, leaving
    /// notifications in between to the turns.
    async fn request(self: &Arc<Self>, method: &str, params: Value) -> Result<Value, Refusal> {
        if self.exited.borrow().is_some() {
            return Err(Refusal::Unanswered);
        }
        // Its own session, so the reply comes back here while the process is
        // kept alive for the request and every turn keeps its own channel.
        let session = self.next_session.fetch_add(1, Ordering::SeqCst);
        let (tx, mut lines) = mpsc::unbounded_channel();
        self.lock_routes().sessions.insert(session, (tx, None));
        let _probe = Probe {
            server: Arc::clone(self),
            session,
        };
        let id = self.next_id();
        self.lock_routes()
            .replies
            .insert(id, (session, method.to_owned()));
        let mut message = json!({"id": id, "method": method});
        if !params.is_null() {
            message["params"] = params;
        }
        if self.write_line(&message).await.is_err() {
            return Err(Refusal::Unanswered);
        }
        let reply = tokio::time::timeout(LIVE_REQUEST_TIMEOUT, async {
            while let Some(line) = lines.recv().await {
                let Ok(message) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                if message["id"].as_u64() == Some(id) {
                    return Some(message);
                }
            }
            None
        })
        .await
        .map_err(|_| Refusal::Unanswered)?;
        let Some(message) = reply else {
            return Err(Refusal::Unanswered);
        };
        if let Some(error) = message.get("error").filter(|error| !error.is_null()) {
            return Err(Refusal::Rpc(error.clone()));
        }
        Ok(message.get("result").cloned().unwrap_or(Value::Null))
    }

    /// The process ended: every open turn's channel closes, and the next
    /// turn starts a new process.
    fn closed(&self) {
        let mut routes = self.lock_routes();
        routes.sessions.clear();
        routes.replies.clear();
        routes.children.clear();
        routes.orphans.clear();
        routes.carried.clear();
        drop(routes);
        self.shown_mcp_startup
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        for (_, timer) in self
            .timers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
        {
            timer.abort();
        }
        if let Some(registry) = self.registry.upgrade() {
            registry.with(|all| {
                if all
                    .get(&self.key)
                    .is_some_and(|s| std::ptr::eq(s.as_ref(), self))
                {
                    all.remove(&self.key);
                }
            });
        }
    }

    fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::SeqCst)
    }

    /// Record a frame in the provider event log of the thread it belongs to.
    fn log_frame(&self, direction: Direction, line: &str, frame: Option<&Value>) {
        if let Some((log, router)) = &self.log {
            let thread = frame.and_then(|frame| {
                router
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .route(direction, frame)
            });
            log.line_for(direction, line, thread.as_deref());
        }
    }

    async fn write_line(&self, message: &Value) -> std::io::Result<()> {
        let mut stdin = self.stdin.lock().await;
        let Some(stdin) = stdin.as_mut() else {
            return Err(std::io::ErrorKind::BrokenPipe.into());
        };
        let mut line = message.to_string();
        self.log_frame(Direction::Outgoing, &line, Some(message));
        line.push('\n');
        stdin.write_all(line.as_bytes()).await?;
        stdin.flush().await
    }

    /// Whether `thread` is loaded with `key`; the thread's unload timer
    /// stops either way, as a turn on it starts.
    pub(super) fn holds(&self, thread: &str, key: &str) -> bool {
        if let Some(timer) = self
            .timers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(thread)
        {
            timer.abort();
        }
        self.loaded
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(thread)
            .is_some_and(|loaded| loaded == key)
    }

    pub(super) fn mark_loaded(&self, thread: &str, key: Option<String>) {
        let mut loaded = self.loaded.lock().unwrap_or_else(|e| e.into_inner());
        match key {
            Some(key) => loaded.insert(thread.to_owned(), key),
            None => loaded.remove(thread),
        };
    }

    fn thread_busy(&self, thread: &str) -> bool {
        self.lock_routes()
            .sessions
            .values()
            .any(|(_, bound)| bound.as_deref() == Some(thread))
    }

    /// `thread/unsubscribe`: Codex unloads the thread (its unload delay is
    /// zero), and its next turn resumes it.
    async fn unload(self: Arc<Self>, thread: String) {
        if self.exited.borrow().is_some() || self.thread_busy(&thread) {
            return;
        }
        self.mark_loaded(&thread, None);
        let id = self.next_id();
        let _ = self
            .write_line(&json!({"id": id, "method": "thread/unsubscribe",
                "params": {"threadId": thread}}))
            .await;
    }

    fn schedule_unload(self: &Arc<Self>, thread: String) {
        let server = Arc::downgrade(self);
        let key = thread.clone();
        let timer = tokio::spawn(async move {
            tokio::time::sleep(THREAD_UNLOAD_DELAY).await;
            if let Some(server) = server.upgrade() {
                server
                    .timers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&key);
                server.unload(key).await;
            }
        });
        if let Some(previous) = self
            .timers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(thread, timer)
        {
            previous.abort();
        }
    }

    fn schedule_release(self: &Arc<Self>) {
        let server = Arc::downgrade(self);
        let timer = tokio::spawn(async move {
            tokio::time::sleep(IDLE_RELEASE_DELAY).await;
            if let Some(server) = server.upgrade() {
                if server.lock_routes().sessions.is_empty() {
                    server.kill();
                }
            }
        });
        if let Some(previous) = self
            .idle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(timer)
        {
            previous.abort();
        }
    }

    /// Stop the process and everything it started.
    fn kill(&self) {
        #[cfg(unix)]
        if let Some(pid) = self.pid.and_then(|pid| i32::try_from(pid).ok()) {
            // SAFETY: kill(2) with a negative pid signals that process group;
            // it touches no memory of ours.
            unsafe { libc::kill(-pid, libc::SIGKILL) };
        }
    }
}

/// The session a request outside any turn talks to the app-server on: the
/// request's own, ended with it.
struct Probe {
    server: Arc<AppServer>,
    session: u64,
}

impl Drop for Probe {
    fn drop(&mut self) {
        let idle = {
            let mut routes = self.server.lock_routes();
            routes
                .replies
                .retain(|_, (session, _)| *session != self.session);
            routes.sessions.remove(&self.session);
            routes
                .children
                .retain(|_, session| *session != self.session);
            routes.sessions.is_empty()
        };
        if idle && self.server.exited.borrow().is_none() {
            self.server.schedule_release();
        }
    }
}

/// Why a request that is no turn's went unanswered.
pub(super) enum Refusal {
    /// The app-server refused it with this JSON-RPC error object.
    Rpc(Value),
    /// No answer came: the process ended, or did not answer in time.
    Unanswered,
}

/// Codex's `mcpSignIn`: the shared app-server's `mcpServerStatus/list`,
/// `mcpServer/oauth/login` and `config/mcpServer/reload`, bound to the one
/// native thread the notice named.
///
/// A thread the app-server unloaded is loaded again the way the reference's
/// `withLoadedThread` does: on Codex's thread-not-found answer, `thread/resume`
/// with the thread's own launch (which the control plane sent with the
/// session, never guessed here), then the request again. The thread stays in
/// the app-server already running for its instance: no process and no session
/// is started for it. Without that launch there is no live provider thread to
/// bind to, and the answer is [`ProviderMcpSignInOutcome::Unsupported`].
pub(crate) async fn mcp_sign_in(
    registry: &Registry,
    session: &crate::workspace::ProviderLiveSession,
    action: &crate::workspace::ProviderMcpSignIn,
) -> crate::workspace::ProviderMcpSignInOutcome {
    use crate::workspace::{ProviderMcpSignIn, ProviderMcpSignInOutcome};
    let server = registry.with(|all| {
        all.get(&session.instance_id)
            .filter(|server| server.exited.borrow().is_none())
            .cloned()
    });
    let Some(server) = server else {
        return ProviderMcpSignInOutcome::NotLive;
    };
    let native = session.native_thread.as_str();
    let loaded = server
        .loaded
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains_key(native);
    if !loaded && resume_params(session, native, false).is_none() {
        return ProviderMcpSignInOutcome::Unsupported;
    }
    match action {
        ProviderMcpSignIn::Start { server: name } => {
            // A notice can outlive its problem, as when another client signed
            // the server in.
            let connected = request_thread(
                &server,
                session,
                "mcpServerStatus/list",
                json!({"serverName": name, "threadId": native, "detail": "toolsAndAuthOnly"}),
            )
            .await
            .ok()
            .is_some_and(|status| {
                status["data"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|entry| {
                        entry["name"].as_str() == Some(name.as_str())
                            && entry["runtimeStatus"] == "connected"
                    })
            });
            if connected {
                return ProviderMcpSignInOutcome::AuthorizationUrl {
                    authorization_url: None,
                };
            }
            // With the thread named, Codex reconnects the server there once the
            // sign-in succeeds.
            let Ok(reply) = request_thread(
                &server,
                session,
                "mcpServer/oauth/login",
                json!({"name": name, "threadId": native}),
            )
            .await
            else {
                return ProviderMcpSignInOutcome::Refused {
                    detail: format!("Couldn't start the sign-in to {name}."),
                };
            };
            let Some(authorization_url) = reply["authorizationUrl"].as_str() else {
                return ProviderMcpSignInOutcome::Refused {
                    detail: format!("Couldn't start the sign-in to {name}."),
                };
            };
            // The reference reads the address it got back: with Codex's redirect
            // and state, the completion waits for Codex's verdict instead of
            // posting to that address.
            let Ok(url) = url::Url::parse(authorization_url) else {
                return ProviderMcpSignInOutcome::Refused {
                    detail: format!(
                        "Codex returned a sign-in page for {name} that T3 Code can't open."
                    ),
                };
            };
            let param = |key: &str| {
                url.query_pairs()
                    .find(|(name, _)| name == key)
                    .map(|(_, value)| value.into_owned())
            };
            if let (Some(redirect_uri), Some(state)) = (param("redirect_uri"), param("state")) {
                let (succeeded, _) = watch::channel(None);
                server
                    .mcp_sign_ins
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(
                        name.clone(),
                        Arc::new(McpSignIn {
                            redirect_uri,
                            state,
                            succeeded,
                        }),
                    );
            }
            ProviderMcpSignInOutcome::AuthorizationUrl {
                authorization_url: Some(authorization_url.to_owned()),
            }
        }
        ProviderMcpSignIn::Complete {
            server: name,
            callback_url,
        } => {
            let sign_in = server
                .mcp_sign_ins
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(name)
                .cloned();
            let Some(sign_in) = sign_in else {
                return ProviderMcpSignInOutcome::Refused {
                    detail: format!("Start the sign-in to {name} again."),
                };
            };
            let fail = |detail: String| ProviderMcpSignInOutcome::Refused { detail };
            // A browser on this machine may already have opened Codex's
            // callback page.
            let mut verdict = *sign_in.succeeded.borrow();
            if verdict.is_none() {
                let callback = match super::sign_in::oauth_callback_url(
                    callback_url,
                    &sign_in.redirect_uri,
                    &sign_in.state,
                ) {
                    Ok(callback) => callback,
                    Err(()) => {
                        return fail(
                            "That address isn't from this sign-in. Paste the address your browser went to after you approved."
                                .into(),
                        )
                    }
                };
                if !super::sign_in::is_loopback_host(callback.host_str()) {
                    return fail(format!(
                        "Codex takes this sign-in at {}. Finish it in a browser that can reach that address.",
                        callback_host(&callback)
                    ));
                }
                // Codex listens on the machine it runs on, which may not be the
                // browser's. Its listener closes once a browser reached it, so a
                // refused request can still win.
                let delivered = deliver_callback(&callback).await;
                verdict = tokio::time::timeout(
                    if delivered {
                        SIGN_IN_DELIVERED_TIMEOUT
                    } else {
                        SIGN_IN_NOT_DELIVERED_TIMEOUT
                    },
                    wait_for_verdict(&sign_in.succeeded),
                )
                .await
                .ok()
                .flatten();
                if verdict.is_none() {
                    return fail(if delivered {
                        format!("Codex didn't finish the sign-in to {name}. Start again.")
                    } else {
                        format!("Codex didn't take the sign-in to {name}. Start again.")
                    });
                }
            }
            // A newer start may have replaced this sign-in while it finished.
            let mut sign_ins = server
                .mcp_sign_ins
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if sign_ins
                .get(name)
                .is_some_and(|current| Arc::ptr_eq(current, &sign_in))
            {
                sign_ins.remove(name);
            }
            drop(sign_ins);
            if verdict != Some(true) {
                return fail(format!("{name} didn't accept the sign-in. Start again."));
            }
            ProviderMcpSignInOutcome::Done
        }
        ProviderMcpSignIn::Reconnect { server: name } => {
            // Codex reconnects every loaded thread's servers from their config,
            // the thread-level entries included.
            match server.request("config/mcpServer/reload", Value::Null).await {
                Ok(_) => ProviderMcpSignInOutcome::Done,
                Err(_) => ProviderMcpSignInOutcome::Refused {
                    detail: super::sign_in::reconnect_failed(name),
                },
            }
        }
    }
}

/// A request about `session`'s native thread, loading the thread again when
/// Codex says it does not hold it (`withLoadedThread` in the reference):
/// `thread/resume` with the thread's own launch, then the request again.
async fn request_thread(
    server: &Arc<AppServer>,
    session: &crate::workspace::ProviderLiveSession,
    method: &str,
    params: Value,
) -> Result<Value, Refusal> {
    let answer = server.request(method, params.clone()).await;
    let Err(Refusal::Rpc(error)) = &answer else {
        return answer;
    };
    if !super::codex::thread_not_found(error) {
        return answer;
    }
    let refresh = server.initialized.lock().await.unwrap_or(false);
    let Some(resume) = resume_params(session, &session.native_thread, refresh) else {
        return answer;
    };
    server.request("thread/resume", resume).await?;
    server.request(method, params).await
}

/// The `thread/resume` parameters that load `native` in the app-server it
/// already ran on: the thread's own turn launch as the control plane sent it
/// (`thread_params` in `codex.rs`), never a guessed one. None when the launch
/// names another driver, another instance's app-server or another native
/// thread.
fn resume_params(
    session: &crate::workspace::ProviderLiveSession,
    native: &str,
    refresh: bool,
) -> Option<Value> {
    let resume = session.resume.as_deref()?;
    let provider = &resume.provider;
    if provider.driver != crate::workspace::provider::CODEX
        || provider.instance_id != session.instance_id
        || provider.resume.as_deref() != Some(native)
    {
        return None;
    }
    // The reference's sign-in resume on the shared app-server carries the
    // thread's config only: no cwd or model.
    let config =
        super::codex::thread_params(&crate::workspace::TurnSpec::default(), provider, refresh)
            ["config"]
            .clone();
    Some(json!({
        "threadId": native,
        // The reference resumes without replaying the thread's turns.
        "excludeTurns": true,
        "config": config,
    }))
}

/// `callback.host`: the host and its port, as the reference names where Codex
/// takes the sign-in.
fn callback_host(callback: &url::Url) -> String {
    let Some(host) = callback.host_str() else {
        return String::new();
    };
    match callback.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    }
}

/// Whether the callback address took the sign-in: any answer counts, as the
/// reference's `HttpClient.get` does, while a refused or unanswered request
/// does not.
pub(super) async fn deliver_callback(callback: &url::Url) -> bool {
    let Ok(client) = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(CALLBACK_TIMEOUT)
        .build()
    else {
        return false;
    };
    client.get(callback.as_str()).send().await.is_ok()
}

/// Codex's verdict on the sign-in, once `mcpServer/oauthLogin/completed`
/// reports it.
async fn wait_for_verdict(succeeded: &watch::Sender<Option<bool>>) -> Option<bool> {
    let mut verdict = succeeded.subscribe();
    let waited = verdict.wait_for(Option::is_some).await.ok()?;
    *waited
}

impl Conn {
    /// The next line Codex sent this turn, or `None` once the process ended.
    pub(super) async fn next_line(&mut self) -> Option<String> {
        self.lines.recv().await
    }

    pub(super) fn next_id(&self) -> u64 {
        self.server.next_id()
    }

    /// Write one message; a request's reply will come back to this turn.
    pub(super) async fn write(&self, message: &Value) -> std::io::Result<()> {
        if let (Some(id), Some(method)) = (message["id"].as_u64(), message["method"].as_str()) {
            self.server
                .lock_routes()
                .replies
                .insert(id, (self.session, method.to_owned()));
        }
        self.server.write_line(message).await
    }

    /// Bind the turn to `thread` (a thread it uses without resuming it). The subagents an
    /// earlier turn of the thread left running come with it: what Codex sent about them since
    /// reaches this turn first, and their tracker is returned.
    pub(super) fn bind(&self, thread: &str) -> Option<super::codex_subagents::Subagents> {
        let mut routes = self.server.lock_routes();
        let entry = routes.sessions.get_mut(&self.session)?;
        entry.1 = Some(thread.to_owned());
        let tx = entry.0.clone();
        let carried = routes.carried.remove(thread)?;
        let adopted: Vec<String> = routes
            .orphans
            .iter()
            .filter(|(_, orphan)| orphan.parent == thread)
            .map(|(child, _)| child.clone())
            .collect();
        for child in adopted {
            if let Some(orphan) = routes.orphans.remove(&child) {
                for line in orphan.buffered {
                    let _ = tx.send(line);
                }
            }
            routes.children.insert(child, self.session);
        }
        Some(carried)
    }

    /// The turn of `parent` (app thread `app_thread`) ended with `subagents` still running:
    /// what Codex sends about them, and what it already sent this turn, is held for the
    /// thread's next turn, and a child that ends wakes the parent.
    pub(super) fn carry(
        &mut self,
        app_thread: &str,
        parent: &str,
        subagents: super::codex_subagents::Subagents,
    ) {
        let running = subagents.running();
        if running.is_empty() {
            return;
        }
        let mut wakes = Vec::new();
        let mut idle = Vec::new();
        {
            let mut routes = self.server.lock_routes();
            for child in &running {
                routes.children.remove(child);
                routes.orphans.insert(
                    child.clone(),
                    Orphan {
                        app_thread: app_thread.to_owned(),
                        parent: parent.to_owned(),
                        buffered: Vec::new(),
                        answer: None,
                    },
                );
            }
            routes.carried.insert(parent.to_owned(), subagents);
            // Frames about a child that reached this turn after it ended.
            while let Ok(line) = self.lines.try_recv() {
                let Ok(message) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                let Some(thread) = message["params"]["threadId"].as_str().map(str::to_owned) else {
                    continue;
                };
                if routes.orphans.contains_key(&thread) {
                    wakes.push(self.server.hold_orphan_line(
                        &mut routes,
                        &thread,
                        line,
                        &message,
                        &mut idle,
                    ));
                }
            }
        }
        self.server.send_idle(idle);
        for wake in wakes {
            self.server.send_wake(wake);
        }
    }

    /// How the process exited, if it has.
    pub(super) async fn exit_status(&mut self) -> Option<std::process::ExitStatus> {
        let mut exited = self.server.exited.clone();
        let _ =
            tokio::time::timeout(Duration::from_secs(2), exited.wait_for(Option::is_some)).await;
        let status = *exited.borrow();
        status.flatten()
    }
}

impl Drop for Conn {
    /// The turn ended: its thread stays loaded until idle, and the process
    /// until no turn has run for a while.
    fn drop(&mut self) {
        let thread = {
            let mut routes = self.server.lock_routes();
            routes
                .replies
                .retain(|_, (session, _)| *session != self.session);
            let thread = routes.sessions.remove(&self.session).and_then(|(_, t)| t);
            routes
                .children
                .retain(|_, session| *session != self.session);
            let idle = routes.sessions.is_empty();
            drop(routes);
            if idle && self.server.exited.borrow().is_none() {
                self.server.schedule_release();
            }
            thread
        };
        if let Some(thread) = thread {
            if self.server.exited.borrow().is_none() {
                self.server.schedule_unload(thread);
            }
        }
    }
}

/// Unload `thread` from its instance's app-server once its turn ended, as
/// the reference's detach does; the process stays.
pub(crate) fn unload_thread(registry: &Registry, instance: &str, thread: &str) {
    let Some(server) = registry.with(|all| all.get(instance).cloned()) else {
        return;
    };
    let thread = thread.to_owned();
    tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + UNLOAD_WAIT;
        while server.thread_busy(&thread) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if let Some(timer) = server
            .timers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&thread)
        {
            timer.abort();
        }
        server.unload(thread).await;
    });
}

/// Stop every shared app-server, once their turns ended or after `grace`
/// (the server is shutting down).
pub(crate) async fn shutdown(registry: &Registry, grace: Duration) {
    let all: Vec<Arc<AppServer>> = registry.with(|all| all.drain().map(|(_, s)| s).collect());
    let deadline = tokio::time::Instant::now() + grace;
    for server in &all {
        while !server.lock_routes().sessions.is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        server.kill();
    }
}

#[cfg(test)]
mod child_tests {
    use super::*;

    #[test]
    fn a_frame_that_starts_a_subagent_names_its_child_thread() {
        let activity = json!({"method": "item/started", "params": {"item": {
            "type": "subAgentActivity", "kind": "started", "agentThreadId": "c1"}}});
        assert_eq!(started_children(&activity), vec!["c1".to_owned()]);
        let spawn = json!({"method": "item/completed", "params": {"item": {
            "type": "collabAgentToolCall", "tool": "spawnAgent", "receiverThreadIds": ["c2", "c3"]}}});
        assert_eq!(
            started_children(&spawn),
            vec!["c2".to_owned(), "c3".to_owned()]
        );
        let ended = json!({"method": "item/started", "params": {"item": {
            "type": "subAgentActivity", "kind": "completed", "agentThreadId": "c1"}}});
        assert!(started_children(&ended).is_empty());
    }
}

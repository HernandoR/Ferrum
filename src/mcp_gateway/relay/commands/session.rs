//! One MCP client. The actor serializes startup and routes replies by ID.
//! Tool calls can overlap, and cancellation can arrive during the handshake.
use super::{rpc_error, Catalog, Launch};
use crate::process_tree::ChildTree;
use axum::body::Bytes;
use indexmap::IndexMap;
use serde_json::{json, Value};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdout, Command};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::time::Instant;

const MAX_FRAME: usize = 8 * 1024 * 1024;
const MAX_PENDING: usize = 64;
const STARTUP: Duration = Duration::from_secs(30);
const ABANDONED: Duration = Duration::from_secs(60);
const SUPERSEDED: Duration = Duration::from_secs(10 * 60);
const EXPIRE: Duration = Duration::from_secs(4 * 60 * 60);

/// Dropping the route's only client handle aborts the actor even if an HTTP
/// request is still waiting on the process or a GET stream is still open.
pub(super) struct Client {
    sender: Sender,
    events: broadcast::Sender<Bytes>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Client {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Client {
    pub(super) fn new(launch: Arc<Launch>, catalog: Arc<Mutex<Catalog>>, hello: Value) -> Self {
        let (tx, rx) = mpsc::channel(MAX_PENDING);
        let events = broadcast::channel(32).0;
        let task = tokio::spawn(
            Session {
                launch,
                catalog,
                hello,
                events: events.clone(),
                ready: None,
                starting: None,
                child: None,
                pending: IndexMap::new(),
            }
            .run(rx),
        );
        Self {
            sender: Sender(tx),
            events,
            task,
        }
    }

    pub(super) fn sender(&self) -> Sender {
        self.sender.clone()
    }
    pub(super) fn closed(&self) -> bool {
        self.task.is_finished()
    }
    pub(super) fn supersede(&self) {
        let _ = self.sender.0.try_send(Input::Supersede);
    }
    pub(super) fn listen(&self) -> broadcast::Receiver<Bytes> {
        let _ = self.sender.0.try_send(Input::Listen);
        self.events.subscribe()
    }
}

enum Input {
    Request(Value, oneshot::Sender<Value>),
    Notify(Value),
    Supersede,
    Listen,
}

#[derive(Clone)]
pub(super) struct Sender(mpsc::Sender<Input>);

struct Cancel<'a>(&'a mpsc::Sender<Input>, Option<Value>);
impl Drop for Cancel<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.1.take() {
            let _ = self.0.try_send(Input::Notify(json!({
                "jsonrpc":"2.0", "method":"notifications/cancelled", "params":{"requestId":id}
            })));
        }
    }
}

impl Sender {
    pub(super) async fn send(&self, msg: Value) -> Option<Value> {
        if msg.get("id").is_none() || msg.get("method").is_none() {
            let _ = self.0.send(Input::Notify(msg)).await;
            return None;
        }
        let id = msg["id"].clone();
        let (tx, rx) = oneshot::channel();
        let _ = self.0.send(Input::Request(msg, tx)).await;
        let mut cancel = Cancel(&self.0, Some(id.clone()));
        let response = rx
            .await
            .unwrap_or_else(|_| rpc_error(&id, -32000, "MCP server stopped or failed to start."));
        cancel.1 = None;
        Some(response)
    }
}

struct Pending {
    msg: Value,
    reply: oneshot::Sender<Value>,
    generation: u64,
}

struct Session {
    launch: Arc<Launch>,
    catalog: Arc<Mutex<Catalog>>,
    hello: Value,
    events: broadcast::Sender<Bytes>,
    ready: Option<Value>,
    starting: Option<Instant>,
    child: Option<Process>,
    pending: IndexMap<String, Pending>,
}

impl Session {
    async fn run(mut self, mut rx: mpsc::Receiver<Input>) {
        let mut last_used = Instant::now();
        let mut listened = false;
        let mut superseded = false;
        let mut check = tokio::time::interval(Duration::from_secs(30));
        loop {
            tokio::select! {
                input = rx.recv() => {
                    match input {
                        None => return,
                        Some(Input::Listen) => { listened = true; last_used = Instant::now(); }
                        Some(Input::Supersede) => superseded = true,
                        Some(Input::Notify(msg)) => {
                            last_used = Instant::now();
                            self.notify(msg);
                        }
                        Some(Input::Request(msg, reply)) => {
                            last_used = Instant::now();
                            self.request(msg, reply);
                        }
                    }
                }
                frame = async { self.child.as_mut().unwrap().read().await }, if self.child.is_some() => {
                    let Some(msg) = frame else { self.stop(); continue };
                    last_used = Instant::now();
                    self.receive(msg);
                }
                _ = async { tokio::time::sleep_until(self.starting.unwrap()).await }, if self.starting.is_some() => {
                    self.stop();
                }
                _ = check.tick() => {
                    if self.events.receiver_count() > 0 || !self.pending.is_empty() {
                        last_used = Instant::now();
                        continue;
                    }
                    let idle = last_used.elapsed();
                    if idle >= EXPIRE { return; }
                    if (listened && idle >= ABANDONED) || (superseded && idle >= SUPERSEDED) {
                        self.stop();
                    }
                }
            }
        }
    }

    fn stop(&mut self) {
        if self.starting.is_some() {
            self.catalog
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear();
        }
        self.child = None;
        self.ready = None;
        self.starting = None;
        self.pending.clear();
    }

    fn send(&mut self, msg: &Value) {
        if self.child.as_ref().is_some_and(|child| !child.send(msg)) {
            self.stop();
        }
    }

    fn notify(&mut self, msg: Value) {
        // Sent once by the relay, including when warming a cached session.
        if msg["method"] == "notifications/initialized" {
            return;
        }
        if msg["method"] == "notifications/cancelled" {
            if let Some(call) = self
                .pending
                .shift_remove(&msg["params"]["requestId"].to_string())
            {
                let _ =
                    call.reply
                        .send(rpc_error(&call.msg["id"], -32800, "MCP request cancelled."));
            }
            if self.starting.is_some() {
                return;
            }
        }
        self.send(&msg);
    }

    fn request(&mut self, msg: Value, reply: oneshot::Sender<Value>) {
        if reply.is_closed() {
            return;
        }
        let id = &msg["id"];
        let method = msg["method"].as_str().unwrap_or_default();
        if method == "ping" {
            let _ = reply.send(json!({"jsonrpc":"2.0","id":id,"result":{}}));
            return;
        }
        if self.pending.len() >= MAX_PENDING || self.pending.contains_key(&id.to_string()) {
            let _ = reply.send(rpc_error(id, -32600, "MCP request unavailable."));
            return;
        }
        let generation = {
            let mut catalog = self.catalog.lock().unwrap_or_else(|e| e.into_inner());
            if self.child.is_none() && (method == "initialize" || cacheable(&msg)) {
                if let Some(result) = catalog.read(method) {
                    let _ = reply.send(json!({"jsonrpc":"2.0","id":id,"result":result}));
                    return;
                }
            }
            catalog.generation
        };
        if let Some(child) = &self.child {
            if self.ready.is_some() && !child.send(&msg) {
                self.stop();
                return;
            }
        } else {
            self.starting = Some(Instant::now() + STARTUP);
            self.child = Process::spawn(&self.launch).ok();
            if !self
                .child
                .as_ref()
                .is_some_and(|child| child.send(&self.hello))
            {
                self.stop();
                return;
            }
        }
        self.pending.insert(
            id.to_string(),
            Pending {
                msg,
                reply,
                generation,
            },
        );
    }

    fn receive(&mut self, msg: Value) {
        if let Some(method) = msg["method"].as_str() {
            if method.ends_with("/list_changed") {
                self.catalog
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clear();
            }
            let event = Bytes::from(format!("event: message\ndata: {msg}\n\n"));
            if self.events.send(event).is_err() && msg.get("id").is_some() {
                self.send(&rpc_error(
                    &msg["id"],
                    -32000,
                    "MCP event stream unavailable.",
                ));
            }
            return;
        }
        if self.starting.is_some() {
            if msg["id"] != self.hello["id"] {
                return;
            }
            let opening = self
                .pending
                .first()
                .is_some_and(|(_, call)| call.msg["method"] == "initialize");
            if opening {
                if let Some((_, call)) = self.pending.shift_remove_index(0) {
                    let _ = call.reply.send(msg.clone());
                }
            }
            if !msg["result"].is_object() {
                self.stop();
                return;
            }
            self.ready = Some(msg["result"].clone());
            self.starting = None;
            self.send(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
            self.pending.retain(|_, call| !call.reply.is_closed());
            if let Some(child) = &self.child {
                if !self.pending.values().all(|call| child.send(&call.msg)) {
                    self.stop();
                }
            }
            return;
        }
        let Some(call) = self.pending.shift_remove(&msg["id"].to_string()) else {
            return;
        };
        if let Some(hello) = &self.ready {
            if cacheable(&call.msg) {
                self.catalog
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .record(
                        call.generation,
                        hello,
                        call.msg["method"].as_str().unwrap_or_default(),
                        &msg["result"],
                    );
            }
        }
        let _ = call.reply.send(msg);
    }
}

fn cacheable(msg: &Value) -> bool {
    // A cursor is only meaningful to the process that issued it. Unknown
    // parameters may change the view, so do not cache them either.
    matches!(
        msg["method"].as_str(),
        Some("tools/list" | "prompts/list" | "resources/list" | "resources/templates/list")
    ) && (msg["params"].is_null() || msg["params"].as_object().is_some_and(|p| p.is_empty()))
}

struct Process {
    _agent: Option<crate::host_resources::Agent>,
    _tree: ChildTree,
    _child: Child,
    stdout: BufReader<ChildStdout>,
    partial: Vec<u8>,
    stdin: mpsc::Sender<Vec<u8>>,
    writer: tokio::task::JoinHandle<()>,
}

impl Drop for Process {
    fn drop(&mut self) {
        self.writer.abort();
    }
}

impl Process {
    fn spawn(launch: &Launch) -> std::io::Result<Self> {
        let mut command = Command::new(&launch.command);
        command
            .args(&launch.args)
            .current_dir(&launch.cwd)
            .env_clear()
            .envs(&launch.environment)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(unix)]
        command.process_group(0);
        let mut child = command.spawn()?;
        #[cfg(windows)]
        let tree = ChildTree::attach_handle(child.raw_handle());
        #[cfg(not(windows))]
        let tree = ChildTree::attach_pid(child.id());
        let stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
        let mut stdin = child.stdin.take().expect("piped stdin");
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(MAX_PENDING + 1);
        let writer = tokio::spawn(async move {
            while let Some(bytes) = rx.recv().await {
                if stdin.write_all(&bytes).await.is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            _agent: child.id().map(|pid| {
                launch
                    .agents
                    .track(pid, &launch.driver, Some(&launch.thread))
            }),
            _tree: tree,
            _child: child,
            stdout,
            partial: Vec::new(),
            stdin: tx,
            writer,
        })
    }

    fn send(&self, msg: &Value) -> bool {
        let mut data = msg.to_string().into_bytes();
        data.push(b'\n');
        self.stdin.try_send(data).is_ok()
    }

    // read_until is cancellation safe, including when an incoming HTTP request
    // wins select halfway through a frame. Only LF separates JSON messages.
    async fn read(&mut self) -> Option<Value> {
        loop {
            let left = MAX_FRAME + 1 - self.partial.len();
            let n = (&mut self.stdout)
                .take(left as u64)
                .read_until(b'\n', &mut self.partial)
                .await
                .ok()?;
            if n == 0 || self.partial.len() > MAX_FRAME {
                return None;
            }
            let msg = serde_json::from_slice::<Value>(&self.partial);
            self.partial.clear();
            if let Ok(msg) = msg {
                if msg.is_object() && msg["jsonrpc"] == "2.0" {
                    return Some(msg);
                }
            }
        }
    }
}

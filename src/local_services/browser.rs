//! Serve a browser tab through Chromium's local DevTools socket. Browser
//! processes and page targets outlive viewers and close with the preview.
use super::previews::{normalize_url, profile_directory};
use crate::AppState;
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use base64::{engine::general_purpose::STANDARD, Engine};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    borrow::Cow,
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpStream, process::Child, sync::watch, time::Instant};
use tokio_tungstenite::{
    connect_async, tungstenite::Message as Wire, MaybeTlsStream, WebSocketStream,
};
use uuid::Uuid;

mod automation;
mod recording;
mod viewport;
use viewport::Size;

type Cdp = WebSocketStream<MaybeTlsStream<TcpStream>>;
#[derive(Default)]
pub(super) struct Browsers {
    processes: HashMap<String, Browser>,
    pages: HashMap<String, Page>,
    /// Why the last launch failed, when the host is at fault.
    launch_failure: Option<String>,
}
struct Browser {
    child: Child,
    origin: String,
    scratch: Option<PathBuf>,
}
impl Drop for Browser {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        if let Some(p) = self.scratch.take() {
            let _ = std::fs::remove_dir_all(p);
        }
    }
}
#[derive(Clone)]
pub(super) struct Page {
    pub thread: String,
    pub tab: String,
    id: String,
    profile: String,
    endpoint: String,
    initial_url: Arc<tokio::sync::Mutex<Option<String>>>,
    automation: Arc<tokio::sync::Mutex<Option<automation::Session>>>,
    activity: Arc<Mutex<Activity>>,
    layout: watch::Sender<Size>,
    dialog: Arc<Dialog>,
    recording: Arc<tokio::sync::Mutex<Option<recording::Recording>>>,
    /// Where a stopped recording is left for the thread to claim.
    attachments: PathBuf,
    closed: watch::Sender<bool>,
    control: Arc<Mutex<Control>>,
    scratch: Arc<tempfile::TempDir>,
    downloads: Arc<Mutex<HashMap<String, String>>>,
    chooser: Arc<Mutex<Option<(Uuid, Uuid, u64)>>>,
    chooser_updates: watch::Sender<Option<Uuid>>,
    /// The agent's pointer, as the viewers' `pointer` messages.
    pointer: tokio::sync::broadcast::Sender<Value>,
}
/// The JavaScript dialog a tab shows, as the reference reports it
/// (`dialogStatus`): its type, message and default prompt text.
#[derive(Default)]
pub(super) struct Dialog(Mutex<Option<Value>>);

impl Dialog {
    /// Records a `Page.javascriptDialogOpening` or `...Closed` event.
    pub(super) fn observe(&self, method: Option<&str>, params: &Value) {
        let clip = |v: &Value| {
            let units: Vec<u16> = v
                .as_str()
                .unwrap_or_default()
                .encode_utf16()
                .take(4000)
                .collect();
            String::from_utf16_lossy(&units)
        };
        match method {
            Some("Page.javascriptDialogOpening") => {
                *self.0.lock().unwrap() = Some(json!({
                    "type": params["type"],
                    "message": clip(&params["message"]),
                    "defaultValue": clip(&params["defaultPrompt"]),
                }));
            }
            Some("Page.javascriptDialogClosed") => *self.0.lock().unwrap() = None,
            _ => {}
        }
    }

    pub(super) fn pending(&self) -> bool {
        self.0.lock().unwrap().is_some()
    }

    pub(super) fn status(&self) -> Value {
        self.0.lock().unwrap().clone().unwrap_or(Value::Null)
    }

    pub(super) fn clear(&self) {
        *self.0.lock().unwrap() = None;
    }
}

struct Activity {
    viewers: usize,
    used: String,
}
struct Control {
    owner: Option<Uuid>,
    requested_size: Option<Size>,
    generation: u64,
    events: watch::Sender<u64>,
}
/// How long the agent's cursor shows at a point before its action, and how
/// long a click's ring leads the click (`AGENT_CURSOR_MOVE_MS`,
/// `AGENT_CURSOR_CLICK_LEAD_MS`).
const AGENT_CURSOR_MOVE: Duration = Duration::from_millis(160);
const AGENT_CURSOR_CLICK_LEAD: Duration = Duration::from_millis(40);
/// Orders pointer messages across every tab, as the reference's `pointerSequence`.
static POINTER_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Page {
    /// `pointerFor`: shows the agent's cursor at a point it is about to act
    /// on, to the tab's viewers and in its recording, then gives them time to
    /// see it; a click also shows its ring. Nothing waits when nobody watches.
    pub(super) async fn report_pointer(&self, x: f64, y: f64, click: bool) {
        let watched = self.activity.lock().unwrap().viewers > 0;
        let recording = self.recording.lock().await.is_some();
        if !watched && !recording {
            return;
        }
        let show = |phase: &'static str| async move {
            let sequence = POINTER_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            let _ = self
                .pointer
                .send(json!({"type":"pointer","phase":phase,"x":x,"y":y,"sequence":sequence}));
            if let Some(recording) = self.recording.lock().await.as_ref() {
                recording.cursor(x, y, phase == "click").await;
            }
        };
        show("move").await;
        tokio::time::sleep(AGENT_CURSOR_MOVE).await;
        if !click {
            return;
        }
        show("click").await;
        tokio::time::sleep(AGENT_CURSOR_CLICK_LEAD).await;
    }

    fn set_controller(&self, id: Uuid, take: bool) {
        let mut c = self.control.lock().unwrap();
        if (take && c.owner.is_none()) || (!take && c.owner == Some(id)) {
            c.owner = take.then_some(id);
            c.requested_size = None;
            c.generation += 1;
        }
        c.events.send_replace(c.generation);
    }
    pub fn download(&self, id: &str) -> Option<(PathBuf, String)> {
        let name = self.downloads.lock().unwrap().get(id)?.clone();
        let path = self.scratch.path().join(id);
        path.is_file().then_some((path, name))
    }
    pub fn upload_dir(&self) -> &Path {
        self.scratch.path()
    }
    pub fn active_chooser(&self, id: &str) -> Option<(Uuid, u64)> {
        let (chooser, viewer, node) = (*self.chooser.lock().unwrap())?;
        (chooser.to_string() == id && self.control.lock().unwrap().owner == Some(viewer))
            .then_some((chooser, node))
    }
    pub async fn choose_files(&self, id: &str, files: &[PathBuf]) -> bool {
        let Some((chooser, node)) = self.active_chooser(id) else {
            return false;
        };
        let Ok((mut cdp, _)) = connect_async(&self.endpoint).await else {
            return false;
        };
        if self.active_chooser(id).is_none() {
            return false;
        }
        let mut seq = 0;
        if command(
            &mut cdp,
            &mut seq,
            "DOM.setFileInputFiles",
            json!({"files":files,"backendNodeId":node}),
        )
        .await
        .is_err()
        {
            return false;
        }
        let success = tokio::time::timeout(Duration::from_secs(8), async {
            while let Some(Ok(Wire::Text(raw))) = cdp.next().await {
                if let Ok(v) = serde_json::from_str::<Value>(&raw) {
                    if v["id"] == seq {
                        return v.get("result").is_some();
                    }
                }
            }
            false
        })
        .await
        .unwrap_or(false);
        let mut active = self.chooser.lock().unwrap();
        if success && active.as_ref().is_some_and(|c| c.0 == chooser) {
            *active = None;
            self.chooser_updates.send_replace(Some(chooser));
        }
        success
    }
    fn status(&self, id: Uuid, operate: bool) -> Value {
        let c = self.control.lock().unwrap();
        json!({"type":"control","canOperate":operate,"controller":match c.owner{None=>"unclaimed",Some(owner) if owner==id=>"you",_=>"another-viewer"},"generation":c.generation,"dialog":self.dialog.status()})
    }
}

/// The browser process a tab runs in: its own for an incognito tab, else its profile's.
fn process_key(id: &str, snap: &Value) -> String {
    match snap["profileId"].as_str().unwrap_or("default") {
        "incognito" => format!("incognito/{id}"),
        profile => format!("persistent/{profile}"),
    }
}

impl Browsers {
    pub fn page(&self, thread: &str, tab: &str) -> Option<Page> {
        self.pages.get(tab).filter(|p| p.thread == thread).cloned()
    }
    /// The tab of `thread` that records: `explicit` if it does, else the
    /// current tab if it does, else the thread's only recording tab.
    pub(super) async fn recording_tab(
        &self,
        thread: &str,
        explicit: Option<&str>,
        current: Option<&str>,
    ) -> Option<Page> {
        let mut recording = Vec::new();
        for page in self.pages.values().filter(|p| p.thread == thread) {
            if page.recording.lock().await.is_some() {
                recording.push(page.clone());
            }
        }
        let wanted = explicit.or(current);
        recording
            .iter()
            .find(|p| Some(p.tab.as_str()) == wanted)
            .cloned()
            .or_else(|| (explicit.is_none() && recording.len() == 1).then(|| recording[0].clone()))
    }
    /// The tab's page, launching its browser if need be. `Err(Some(message))`
    /// when the browser is not installed yet (`PreviewBrowser.executable`),
    /// `Err(None)` when the tab could not be opened otherwise.
    pub async fn open(&mut self, dir: &Path, snap: &Value) -> Result<Page, Option<String>> {
        let id = snap["tabId"].as_str().ok_or(None)?;
        if let Some(page) = self.pages.get(id) {
            return Ok(page.clone());
        }
        let executable = if self.processes.contains_key(&process_key(id, snap)) {
            None
        } else {
            let home = crate::config::state_base_dir(dir);
            Some(
                crate::preview_browser::for_home(home)
                    .executable()
                    .await
                    .map_err(|error| Some(error.message()))?,
            )
        };
        self.launch_failure = None;
        let page = self.launch(dir, snap, executable).await;
        page.ok_or_else(|| self.launch_failure.take())
    }

    async fn launch(
        &mut self,
        dir: &Path,
        snap: &Value,
        executable: Option<PathBuf>,
    ) -> Option<Page> {
        let id = snap["tabId"].as_str()?;
        let profile_id = snap["profileId"].as_str().unwrap_or("default");
        let ephemeral = profile_id == "incognito";
        let key = process_key(id, snap);
        if !self.processes.contains_key(&key) {
            let executable = executable?;
            let path = if ephemeral {
                dir.join("server-browser/scratch")
                    .join(Uuid::new_v4().to_string())
            } else {
                profile_directory(dir, profile_id)
            };
            std::fs::create_dir_all(&path).ok()?;
            let port = std::net::TcpListener::bind(("127.0.0.1", 0))
                .ok()?
                .local_addr()
                .ok()?
                .port();
            let origin = format!("http://127.0.0.1:{port}");
            let mut command = crate::login_shell::tokio_command(&executable);
            // Chrome keeps its sandbox unless `T3CODE_SERVER_BROWSER_SANDBOX=0`.
            if crate::preview_browser_host::sandbox_disabled() {
                command.arg("--no-sandbox");
            }
            let mut child = command
                .args([
                    "--headless",
                    "--no-first-run",
                    "--disable-gpu",
                    "--force-device-scale-factor=2",
                    "--disable-blink-features=AutomationControlled",
                    "--force-color-profile=srgb",
                    "--hide-scrollbars",
                    "--no-default-browser-check",
                    "--disable-dev-shm-usage",
                    "--remote-debugging-address=127.0.0.1",
                ])
                .arg(format!("--remote-debugging-port={port}"))
                .arg(format!("--user-data-dir={}", path.display()))
                .arg("about:blank")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .ok()?;
            // The tail of Chrome's stderr, read for as long as it runs.
            let stderr_tail: Arc<Mutex<String>> = Arc::default();
            let (stderr_done, mut stderr_drained) = tokio::sync::watch::channel(false);
            if let Some(mut stderr) = child.stderr.take() {
                let tail = stderr_tail.clone();
                tokio::spawn(async move {
                    use tokio::io::AsyncReadExt;
                    let _done = stderr_done;
                    let mut chunk = [0u8; 4096];
                    while let Ok(n) = stderr.read(&mut chunk).await {
                        if n == 0 {
                            break;
                        }
                        let mut tail = tail.lock().unwrap();
                        tail.push_str(&String::from_utf8_lossy(&chunk[..n]));
                        let excess = tail.len().saturating_sub(2048);
                        if excess > 0 {
                            let cut = (excess..=tail.len())
                                .find(|i| tail.is_char_boundary(*i))
                                .unwrap_or(0);
                            tail.drain(..cut);
                        }
                    }
                });
            }
            let mut ready = false;
            for _ in 0..80 {
                if child.try_wait().ok()?.is_some() {
                    break;
                }
                if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
                    ready = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            if !ready {
                if child.try_wait().ok().flatten().is_some() {
                    let _ = tokio::time::timeout(
                        Duration::from_secs(1),
                        stderr_drained.wait_for(|d| *d),
                    )
                    .await;
                    let stderr = stderr_tail.lock().unwrap().clone();
                    let setup = crate::preview_browser_host::setup_command(Some(
                        crate::config::state_base_dir(dir),
                    ));
                    let output = crate::preview_browser_host::launcher_output(&stderr);
                    self.launch_failure =
                        crate::preview_browser_host::diagnose(&executable, output, &setup)
                            .await
                            .map(|error| error.message());
                }
                return None;
            }
            self.processes.insert(
                key.clone(),
                Browser {
                    child,
                    origin,
                    scratch: ephemeral.then_some(path),
                },
            );
        }
        let browser = self.processes.get(&key)?;
        let url = "about:blank";
        let mut address = url::Url::parse(&format!("{}/json/new", browser.origin)).ok()?;
        address.set_query(Some(
            &url::form_urlencoded::byte_serialize(url.as_bytes()).collect::<String>(),
        ));
        let r = reqwest::Client::new()
            .put(address)
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?
            .json::<Value>()
            .await
            .ok()?;
        let page = Page {
            thread: snap["threadId"].as_str()?.to_owned(),
            tab: id.to_owned(),
            id: r["id"].as_str()?.to_owned(),
            profile: key,
            endpoint: r["webSocketDebuggerUrl"].as_str()?.to_owned(),
            initial_url: Arc::new(tokio::sync::Mutex::new(
                snap["navStatus"]["url"].as_str().map(str::to_owned),
            )),
            automation: Default::default(),
            layout: watch::channel(Size::DEFAULT).0,
            dialog: Default::default(),
            recording: Default::default(),
            attachments: crate::config::ServerPaths::from_state_dir(dir).attachments,
            activity: Arc::new(Mutex::new(Activity {
                viewers: 0,
                used: super::timestamp(),
            })),
            closed: watch::channel(false).0,
            scratch: Arc::new(tempfile::tempdir().ok()?),
            downloads: Default::default(),
            chooser: Default::default(),
            chooser_updates: watch::channel(None).0,
            pointer: tokio::sync::broadcast::channel(64).0,
            control: Arc::new(Mutex::new(Control {
                owner: None,
                requested_size: None,
                generation: 0,
                events: watch::channel(0).0,
            })),
        };
        self.pages.insert(id.to_owned(), page.clone());
        Some(page)
    }
    pub async fn close(&mut self, thread: Option<&str>, tab: Option<&str>, profile: Option<&str>) {
        let ids: Vec<_> = self
            .pages
            .iter()
            .filter(|(id, p)| {
                thread.is_none_or(|t| p.thread == t)
                    && tab.is_none_or(|t| *id == t)
                    && profile.is_none_or(|k| p.profile == format!("persistent/{k}"))
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            let p = self.pages.remove(&id).unwrap();
            p.closed.send_replace(true);
            if let Some(browser) = self.processes.get(&p.profile) {
                let _ = reqwest::Client::new()
                    .get(format!("{}/json/close/{}", browser.origin, p.id))
                    .send()
                    .await;
            }
            if !self.pages.values().any(|page| page.profile == p.profile) {
                if let Some(mut browser) = self.processes.remove(&p.profile) {
                    let _ = browser.child.kill().await;
                }
            }
        }
    }
}
async fn command(cdp: &mut Cdp, i: &mut u64, method: &str, params: Value) -> Result<u64, ()> {
    *i += 1;
    cdp.send(Wire::Text(
        json!({"id":i,"method":method,"params":params}).to_string(),
    ))
    .await
    .map_err(|_| ())?;
    Ok(*i)
}
fn user_command(m: &Value) -> Option<(&'static str, Value)> {
    match m["type"].as_str()? {
        "navigate" => Some((
            "Page.navigate",
            json!({"url":normalize_url(m["url"].as_str()?).ok()?}),
        )),
        "reload" => Some(("Page.reload", json!({"ignoreCache":m["ignoreCache"]==true}))),
        "stopLoading" => Some(("Page.stopLoading", json!({}))),
        "mouse" | "wheel" => {
            let ty = if m["type"] == "wheel" {
                "mouseWheel"
            } else {
                match m["action"].as_str() {
                    Some("down") => "mousePressed",
                    Some("up") => "mouseReleased",
                    _ => "mouseMoved",
                }
            };
            let mut p = json!({"type":ty,"x":m["x"].as_f64().unwrap_or(0.0),"y":m["y"].as_f64().unwrap_or(0.0)});
            for k in ["buttons", "clickCount", "deltaX", "deltaY", "modifiers"] {
                if m[k].is_number() {
                    p[k] = m[k].clone();
                }
            }
            if let Some(button @ ("none" | "left" | "right" | "middle")) = m["button"].as_str() {
                p["button"] = json!(button);
            }
            Some(("Input.dispatchMouseEvent", p))
        }
        "key" => {
            let mut p = json!({"type":if m["action"]=="up"{"keyUp"}else if m["text"].is_string(){"keyDown"}else{"rawKeyDown"}});
            for k in ["key", "code", "text"] {
                if m[k].is_string() {
                    p[k] = m[k].clone();
                }
            }
            Some(("Input.dispatchKeyEvent", p))
        }
        "text" | "paste" => Some(("Input.insertText", json!({"text":m["text"].as_str()?}))),
        "dialog" => Some((
            "Page.handleJavaScriptDialog",
            json!({"accept":m["accept"].as_bool()?,"promptText":m["promptText"].as_str().unwrap_or_default()}),
        )),
        _ => None,
    }
}
pub(super) async fn viewer(
    socket: WebSocket,
    page: Page,
    state: Arc<AppState>,
    params: HashMap<String, String>,
) {
    let viewer = Uuid::new_v4();
    struct ViewerPresence(Page, Uuid);
    impl Drop for ViewerPresence {
        fn drop(&mut self) {
            self.0.set_controller(self.1, false);
            self.0.activity.lock().unwrap().viewers -= 1;
        }
    }
    let _presence = ViewerPresence(page.clone(), viewer);
    page.activity.lock().unwrap().viewers += 1;
    let _ = stream(socket, &page, state, viewer, &params).await;
}

fn jpeg(frame: &Value) -> Option<Vec<u8>> {
    STANDARD.decode(frame["data"].as_str()?).ok()
}

fn jpeg_size(bytes: &[u8]) -> Option<(u64, u64)> {
    if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != 0xD8 {
        return None;
    }
    let mut i = 2;
    while i + 1 < bytes.len() {
        while i < bytes.len() && bytes[i] != 0xFF {
            i += 1;
        }
        while i < bytes.len() && bytes[i] == 0xFF {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let marker = bytes[i];
        i += 1;
        if marker == 0xD8 || marker == 0xD9 || marker == 0x01 || (0xD0..=0xD7).contains(&marker) {
            continue;
        }
        if i + 2 > bytes.len() {
            break;
        }
        let len = u16::from_be_bytes([bytes[i], bytes[i + 1]]) as usize;
        if len < 2 || i + len > bytes.len() {
            break;
        }
        if matches!(
            marker,
            0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF
        ) && len >= 7
        {
            let height = u16::from_be_bytes([bytes[i + 3], bytes[i + 4]]) as u64;
            let width = u16::from_be_bytes([bytes[i + 5], bytes[i + 6]]) as u64;
            return (width > 0 && height > 0).then_some((width, height));
        }
        i += len;
    }
    None
}

const SHRINK_IMAGE: &str = r#"async function (encoded, mimeType, width, height, quality) {
  const bytes = Uint8Array.from(atob(encoded), (char) => char.charCodeAt(0));
  const bitmap = await createImageBitmap(new Blob([bytes], { type: mimeType }));
  // Namespaced, as an XML document's createElement makes a plain element with no getContext.
  const canvas = document.createElementNS("http://www.w3.org/1999/xhtml", "canvas");
  canvas.width = width;
  canvas.height = height;
  const context = canvas.getContext("2d");
  context.imageSmoothingQuality = "high";
  context.drawImage(bitmap, 0, 0, width, height);
  bitmap.close();
  const prefix = "data:" + mimeType + ";base64,";
  const url = quality === undefined ? canvas.toDataURL(mimeType) : canvas.toDataURL(mimeType, quality);
  return url.slice(prefix.length);
}"#;

enum StillState {
    Capture {
        id: u64,
        deadline: Instant,
    },
    FrameTree {
        id: u64,
        encoded: String,
        fallback: Vec<u8>,
        width: u64,
        height: u64,
        deadline: Instant,
    },
    IsolatedWorld {
        id: u64,
        encoded: String,
        fallback: Vec<u8>,
        width: u64,
        height: u64,
        deadline: Instant,
    },
    Shrink {
        id: u64,
        fallback: Vec<u8>,
        deadline: Instant,
    },
}

impl StillState {
    fn id(&self) -> u64 {
        match self {
            Self::Capture { id, .. }
            | Self::FrameTree { id, .. }
            | Self::IsolatedWorld { id, .. }
            | Self::Shrink { id, .. } => *id,
        }
    }
    fn deadline(&self) -> Instant {
        match self {
            Self::Capture { deadline, .. }
            | Self::FrameTree { deadline, .. }
            | Self::IsolatedWorld { deadline, .. }
            | Self::Shrink { deadline, .. } => *deadline,
        }
    }
    fn fallback(self) -> Option<Vec<u8>> {
        match self {
            Self::Capture { .. } => None,
            Self::FrameTree { fallback, .. }
            | Self::IsolatedWorld { fallback, .. }
            | Self::Shrink { fallback, .. } => Some(fallback),
        }
    }
}

async fn capture_still(cdp: &mut Cdp, sequence: &mut u64, quality: u64) -> Result<StillState, ()> {
    let id = command(
        cdp,
        sequence,
        "Page.captureScreenshot",
        json!({"format":"jpeg","quality":quality}),
    )
    .await?;
    Ok(StillState::Capture {
        id,
        deadline: Instant::now() + Duration::from_secs(2),
    })
}

async fn deadline(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

enum FrameAck {
    Still,
    Live { id: u64, at: Instant },
}
impl FrameAck {
    fn live(id: u64) -> Self {
        Self::Live {
            id,
            at: Instant::now() + Duration::from_millis(100),
        }
    }
}
struct Frame {
    bytes: Vec<u8>,
    ack: FrameAck,
}

// One sent frame awaits viewer acknowledgment. Keep only the newest waiting image,
// releasing superseded live frames back to Chromium without stalling viewer input.
#[derive(Default)]
struct ViewerFrames {
    sent: Option<FrameAck>,
    waiting: Option<Frame>,
    acks: VecDeque<(Instant, u64)>,
    live_count: usize,
}
impl ViewerFrames {
    fn release(&mut self, ack: FrameAck) {
        if let FrameAck::Live { id, at } = ack {
            let index = self.acks.partition_point(|(other, _)| *other <= at);
            self.acks.insert(index, (at, id));
        }
    }
    async fn send(&mut self, socket: &mut WebSocket, frame: Frame) -> Result<(), ()> {
        socket
            .send(Message::Binary(frame.bytes))
            .await
            .map_err(|_| ())?;
        self.sent = Some(frame.ack);
        Ok(())
    }
    async fn offer(&mut self, socket: &mut WebSocket, frame: Frame) -> Result<(), ()> {
        if matches!(frame.ack, FrameAck::Live { .. }) {
            self.live_count += 1;
        }
        if self.sent.is_none() {
            self.send(socket, frame).await?
        } else if let Some(previous) = self.waiting.replace(frame) {
            self.release(previous.ack);
        }
        Ok(())
    }
    async fn acknowledge(&mut self, socket: &mut WebSocket) -> Result<(), ()> {
        if let Some(ack) = self.sent.take() {
            self.release(ack)
        }
        if let Some(frame) = self.waiting.take() {
            self.send(socket, frame).await?
        }
        Ok(())
    }
}
async fn stream(
    mut socket: WebSocket,
    page: &Page,
    state: Arc<AppState>,
    viewer: Uuid,
    params: &HashMap<String, String>,
) -> Result<(), ()> {
    let (mut cdp, _) = connect_async(&page.endpoint).await.map_err(|_| ())?;
    let mut sequence = 0;
    let mut gone = page.closed.subscribe();
    let can_operate = params.get("interactive").is_none_or(|s| s != "false");
    if can_operate {
        page.set_controller(viewer, true);
        drop(page.automation.lock().await);
    }
    let mut control = page.control.lock().unwrap().events.subscribe();
    let mut pointer = page.pointer.subscribe();
    let owns = page.control.lock().unwrap().owner == Some(viewer);
    command(
        &mut cdp,
        &mut sequence,
        "Page.setInterceptFileChooserDialog",
        json!({"enabled":owns}),
    )
    .await?;
    let param = |k: &str, fallback: u64, max: u64| {
        params
            .get(k)
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(fallback)
            .min(max)
    };
    let quality = param("quality", 70, 100);
    let w = param("maxWidth", 1280, 7680);
    let h = param("maxHeight", 800, 4320);
    let mut layout = page
        .viewer_layout(&state.local.previews)
        .await
        .map_err(|_| ())?;
    command(&mut cdp, &mut sequence, "Page.enable", json!({})).await?;
    // Begin navigating when the target is ready, independently of Chromium's first paint.
    {
        let mut initial = page.initial_url.lock().await;
        if let Some(url) = initial.as_ref() {
            command(&mut cdp, &mut sequence, "Page.navigate", json!({"url":url})).await?;
            *initial = None;
        }
    }
    let start = command(
        &mut cdp,
        &mut sequence,
        "Page.startScreencast",
        json!({"format":"jpeg","quality":quality,"maxWidth":w,"maxHeight":h}),
    )
    .await?;
    let info = || json!({"expression":"JSON.stringify({url:location.href,title:document.title,ready:document.readyState})","returnByValue":true});
    let mut document = command(&mut cdp, &mut sequence, "Runtime.evaluate", info()).await?;
    socket
        .send(Message::Text(page.status(viewer, can_operate).to_string()))
        .await
        .map_err(|_| ())?;
    let initial_viewport = layout.borrow_and_update().event();
    socket
        .send(Message::Text(initial_viewport))
        .await
        .map_err(|_| ())?;
    command(
        &mut cdp,
        &mut sequence,
        "Browser.setDownloadBehavior",
        json!({"behavior":"allowAndName","eventsEnabled":true,"downloadPath":page.scratch.path()}),
    )
    .await?;
    let mut pending_downloads = HashMap::<String, String>::new();
    let mut chooser_updates = page.chooser_updates.subscribe();
    let mut frames = ViewerFrames::default();
    let mut live = false;
    let mut still = None;
    let mut request_still = false;
    let mut settle = None;
    let mut overlap = false;
    loop {
        if request_still && still.is_none() {
            still = Some(capture_still(&mut cdp, &mut sequence, quality).await?);
            request_still = false;
        }
        tokio::select! {
            _=gone.changed()=>{let _=socket.send(Message::Close(Some(CloseFrame{code:4404,reason:Cow::Borrowed("tab closed")}))).await;break;}
            _=layout.changed()=>{
                let event = layout.borrow_and_update().event();
                socket.send(Message::Text(event)).await.map_err(|_| ())?;
            }
            shown=pointer.recv()=>{
                if let Ok(shown)=shown{socket.send(Message::Text(shown.to_string())).await.map_err(|_|())?;}
            }
            _=control.changed()=>{
                let owns=page.control.lock().unwrap().owner==Some(viewer);
                command(&mut cdp,&mut sequence,"Page.setInterceptFileChooserDialog",json!({"enabled":owns})).await?;
                socket.send(Message::Text(page.status(viewer,can_operate).to_string())).await.map_err(|_|())?;
            }
            _=chooser_updates.changed()=>{
                let id=*chooser_updates.borrow();
                if let Some(id)=id{socket.send(Message::Text(json!({"type":"fileChooserClosed","id":id}).to_string())).await.map_err(|_|())?;}
            }
            event=cdp.next()=>{
                let Some(Ok(Wire::Text(raw)))=event else{break};let Ok(e)=serde_json::from_str::<Value>(&raw)else{continue};
                if e["id"] == start && !live {
                    request_still = true;
                }
                if still.as_ref().is_some_and(|s| e["id"] == s.id()) {
                    let state = still.take().unwrap();
                    match state {
                        StillState::Capture { deadline, .. } => {
                            if let Some(encoded) = e["result"]["data"].as_str() {
                                if let Ok(bytes) = STANDARD.decode(encoded) {
                                    let shrunk = if !page.dialog.pending() {
                                        jpeg_size(&bytes).filter(|&(bw, bh)| bw > w || bh > h)
                                    } else {
                                        None
                                    };
                                    if let Some((bw, bh)) = shrunk {
                                        let now = Instant::now();
                                        let shrink_deadline =
                                            deadline.min(now + Duration::from_millis(500));
                                        if shrink_deadline > now {
                                            let scale = (w as f64 / bw as f64)
                                                .min(h as f64 / bh as f64);
                                            let target_w =
                                                ((bw as f64 * scale).round() as u64).max(1);
                                            let target_h =
                                                ((bh as f64 * scale).round() as u64).max(1);
                                            let id = command(
                                                &mut cdp,
                                                &mut sequence,
                                                "Page.getFrameTree",
                                                json!({}),
                                            )
                                            .await?;
                                            still = Some(StillState::FrameTree {
                                                id,
                                                encoded: encoded.to_owned(),
                                                fallback: bytes,
                                                width: target_w,
                                                height: target_h,
                                                deadline: shrink_deadline,
                                            });
                                        } else {
                                            frames
                                                .offer(
                                                    &mut socket,
                                                    Frame {
                                                        bytes,
                                                        ack: FrameAck::Still,
                                                    },
                                                )
                                                .await?;
                                        }
                                    } else {
                                        frames
                                            .offer(
                                                &mut socket,
                                                Frame {
                                                    bytes,
                                                    ack: FrameAck::Still,
                                                },
                                            )
                                            .await?;
                                    }
                                }
                            }
                        }
                        StillState::FrameTree {
                            encoded,
                            fallback,
                            width,
                            height,
                            deadline,
                            ..
                        } => {
                            if let Some(frame_id) = e["result"]["frameTree"]["frame"]["id"].as_str()
                            {
                                let id = command(
                                    &mut cdp,
                                    &mut sequence,
                                    "Page.createIsolatedWorld",
                                    json!({"frameId":frame_id,"worldName":"t3-preview-screenshot"}),
                                )
                                .await?;
                                still = Some(StillState::IsolatedWorld {
                                    id,
                                    encoded,
                                    fallback,
                                    width,
                                    height,
                                    deadline,
                                });
                            } else {
                                frames
                                    .offer(
                                        &mut socket,
                                        Frame {
                                            bytes: fallback,
                                            ack: FrameAck::Still,
                                        },
                                    )
                                    .await?;
                            }
                        }
                        StillState::IsolatedWorld {
                            encoded,
                            fallback,
                            width,
                            height,
                            deadline,
                            ..
                        } => {
                            if let Some(ctx) = e["result"]["executionContextId"].as_u64() {
                                let q = ((quality as f64) / 100.0).clamp(0.01, 1.0);
                                let id = command(
                                    &mut cdp,
                                    &mut sequence,
                                    "Runtime.callFunctionOn",
                                    json!({
                                        "functionDeclaration": SHRINK_IMAGE,
                                        "executionContextId": ctx,
                                        "arguments": [
                                            {"value": encoded},
                                            {"value": "image/jpeg"},
                                            {"value": width},
                                            {"value": height},
                                            {"value": q},
                                        ],
                                        "awaitPromise": true,
                                        "returnByValue": true,
                                    }),
                                )
                                .await?;
                                still = Some(StillState::Shrink {
                                    id,
                                    fallback,
                                    deadline,
                                });
                            } else {
                                frames
                                    .offer(
                                        &mut socket,
                                        Frame {
                                            bytes: fallback,
                                            ack: FrameAck::Still,
                                        },
                                    )
                                    .await?;
                            }
                        }
                        StillState::Shrink { fallback, .. } => {
                            let bytes = if e["result"].get("exceptionDetails").is_none() {
                                e["result"]["result"]["value"]
                                    .as_str()
                                    .and_then(|s| STANDARD.decode(s).ok())
                                    .unwrap_or(fallback)
                            } else {
                                fallback
                            };
                            frames
                                .offer(
                                    &mut socket,
                                    Frame {
                                        bytes,
                                        ack: FrameAck::Still,
                                    },
                                )
                                .await?;
                        }
                    }
                }
                if e["id"]==document{
                    if let Some(doc)=e["result"]["result"]["value"].as_str().and_then(|s|serde_json::from_str::<Value>(s).ok()){
                        if let Some(url)=doc["url"].as_str().filter(|u|*u!="about:blank"){state.local.previews.page_status(&page.thread,&page.tab,json!({"_tag":if doc["ready"]=="complete"{"Success"}else{"Loading"},"url":url,"title":doc["title"].as_str().unwrap_or("")}));}
                    }
                }
                match e["method"].as_str(){
                    Some(method @ ("Page.javascriptDialogOpening" | "Page.javascriptDialogClosed")) => page.dialog.observe(Some(method), &e["params"]),
                    Some("Page.fileChooserOpened") if page.control.lock().unwrap().owner==Some(viewer)=>{
                        if let Some(node)=e["params"]["backendNodeId"].as_u64(){
                            let id=Uuid::new_v4();*page.chooser.lock().unwrap()=Some((id,viewer,node));
                            socket.send(Message::Text(json!({"type":"fileChooser","id":id,"multiple":e["params"]["mode"]=="selectMultiple","accept":""}).to_string())).await.map_err(|_|())?;
                        }
                    }
                    Some("Browser.downloadWillBegin"|"Page.downloadWillBegin") if e["params"]["frameId"]==page.id=>{
                        if let Some((guid,name))=e["params"]["guid"].as_str().zip(e["params"]["suggestedFilename"].as_str()).filter(|(id,_)|Uuid::parse_str(id).is_ok()){
                            pending_downloads.insert(guid.to_owned(),name.to_owned());
                        }
                    }
                    Some("Browser.downloadProgress"|"Page.downloadProgress")=>{
                        let event=&e["params"];if let Some(guid)=event["guid"].as_str(){if event["state"]=="completed"{if let Some(name)=pending_downloads.remove(guid){
                            let path=page.scratch.path().join(guid);
                            if let Ok(stat)=std::fs::metadata(path){page.downloads.lock().unwrap().insert(guid.to_owned(),name.clone());
                                if page.control.lock().unwrap().owner==Some(viewer){socket.send(Message::Text(json!({"type":"download","id":guid,"fileName":name,"sizeBytes":stat.len()}).to_string())).await.map_err(|_|())?;}
                            }
                        }}else if event["state"]=="canceled"{pending_downloads.remove(guid);}}
                    }
                    Some("Page.screencastFrame")=>{
                        live=true;
                        let data=&e["params"];
                        if let (Some(bytes),Some(id))=(jpeg(data), data["sessionId"].as_u64()){
                            overlap |= frames.live_count > 0;
                            settle=Some(Instant::now()+Duration::from_millis(200));
                            frames.offer(&mut socket,Frame{bytes,ack:FrameAck::live(id)}).await?;
                        }
                    }
                    Some("Page.loadEventFired"|"Page.frameNavigated")=>{document=command(&mut cdp,&mut sequence,"Runtime.evaluate",info()).await?;}
                    _=>{}
                }
            }
            _ = deadline(still.as_ref().map(StillState::deadline)) => {
                if let Some(bytes) = still.take().and_then(StillState::fallback) {
                    frames.offer(&mut socket, Frame { bytes, ack: FrameAck::Still }).await?;
                }
            }
            _=deadline(settle)=>{
                settle=None;
                request_still |= overlap;
                overlap=false;
            }
            _=deadline(frames.acks.front().map(|(at,_)|*at))=>{
                let (_,id)=frames.acks.pop_front().expect("ack deadline");
                frames.live_count-=1;
                command(&mut cdp,&mut sequence,"Page.screencastFrameAck",json!({"sessionId":id})).await?;
            }
            msg=socket.recv()=>{
                let raw = match msg {
                    Some(Ok(Message::Text(raw))) => raw,
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                    _ => break,
                };let Ok(m)=serde_json::from_str::<Value>(&raw)else{continue};
                match m["type"].as_str(){
                    Some("ack")=>frames.acknowledge(&mut socket).await?,
                    Some("takeControl") if can_operate=>{page.set_controller(viewer,true);drop(page.automation.lock().await);},
                    Some("releaseControl") if can_operate=>page.set_controller(viewer,false),
                    Some("resize" | "viewport") if page.control.lock().unwrap().owner == Some(viewer) => {
                        page.viewer_resize(&state.local.previews, viewer, &m).await.map_err(|_| ())?;
                    }
                    _ if page.control.lock().unwrap().owner==Some(viewer)=>{if let Some((method,p))=user_command(&m){command(&mut cdp,&mut sequence,method,p).await?;}}
                    _=>{}
                }
            }
        }
    }
    Ok(())
}

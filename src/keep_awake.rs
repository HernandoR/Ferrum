//! Holding the host awake while agents work, as the reference's
//! `background/KeepAwake.ts` does.
//!
//! The service watches the setting and the active runs, and while both call
//! for it holds a platform sleep inhibitor. The inhibitor is released 60
//! seconds after the last run stops, so short gaps between runs keep the same
//! hold. Only the server binary enables it; a server a test builds leaves it
//! off and never starts a real inhibitor.

use crate::process_tree::ChildTree;
use crate::AppState;
use serde_json::Value;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;

/// The reference's `RELEASE_GRACE`: a gap shorter than this keeps the same
/// hold.
pub(crate) const RELEASE_GRACE: Duration = Duration::from_secs(60);
/// The reference's retry schedule starts at five seconds, then doubles.
pub(crate) const INITIAL_BACKOFF: Duration = Duration::from_secs(5);
/// The reference's retry schedule caps at ten minutes.
pub(crate) const MAX_BACKOFF: Duration = Duration::from_secs(10 * 60);

/// Whether this server process holds a sleep inhibitor. Disabled by default
/// so tests and library embeddings do not touch the host's power state.
#[derive(Debug, Default)]
pub(crate) struct KeepAwake {
    enabled: AtomicBool,
}

impl KeepAwake {
    pub(crate) fn enable(&self) {
        self.enabled.store(true, Ordering::SeqCst);
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::SeqCst)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StdinMode {
    Ignore,
    Pipe,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CommandSpec {
    program: String,
    args: Vec<String>,
    stdin: StdinMode,
}

const WINDOWS_HOLD_SCRIPT: &str = r#"$t = Add-Type -Name Power -Namespace T3 -PassThru -MemberDefinition '[DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint f);'; [void]$t::SetThreadExecutionState([uint32]2147483649); [Console]::Out.WriteLine()"#;
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x08000000;

fn windows_powershell_path(get: impl Fn(&str) -> Option<String>) -> String {
    let root = ["SystemRoot", "SYSTEMROOT", "windir"]
        .iter()
        .find_map(|key| get(key).filter(|value| !value.is_empty()))
        .unwrap_or_else(|| r"C:\Windows".to_owned());
    format!("{root}\\System32\\WindowsPowerShell\\v1.0\\powershell.exe")
}

/// The reference's `inhibitorCommand`: the command to run while a hold is
/// wanted, with one stdout line written once the inhibitor is held.
fn inhibitor_command(
    platform: &str,
    server_pid: u32,
    is_wsl: bool,
    get_env: impl Fn(&str) -> Option<String>,
) -> Option<CommandSpec> {
    let pid = server_pid.to_string();
    if is_wsl {
        return Some(CommandSpec {
            program: "powershell.exe".into(),
            args: vec![
                "-NoProfile".into(),
                "-NonInteractive".into(),
                "-Command".into(),
                format!("{WINDOWS_HOLD_SCRIPT}; [void][Console]::In.ReadToEnd()"),
            ],
            stdin: StdinMode::Pipe,
        });
    }
    match platform {
        "darwin" => Some(CommandSpec {
            program: "sh".into(),
            args: vec![
                "-c".into(),
                "echo && exec caffeinate -i -w \"$0\"".into(),
                pid,
            ],
            stdin: StdinMode::Ignore,
        }),
        "linux" => Some(CommandSpec {
            program: "systemd-inhibit".into(),
            args: vec![
                "--what=sleep".into(),
                "--who=T3 Code".into(),
                "--why=Agents are working".into(),
                "--mode=block".into(),
                "sh".into(),
                "-c".into(),
                "echo && exec tail --pid=\"$0\" -f /dev/null".into(),
                pid,
            ],
            stdin: StdinMode::Ignore,
        }),
        "win32" => Some(CommandSpec {
            program: windows_powershell_path(&get_env),
            args: vec![
                "-NoProfile".into(),
                "-NonInteractive".into(),
                "-Command".into(),
                format!("{WINDOWS_HOLD_SCRIPT}; Wait-Process -Id {server_pid}"),
            ],
            stdin: StdinMode::Ignore,
        }),
        _ => None,
    }
}

fn current_platform() -> &'static str {
    if cfg!(target_os = "macos") {
        "darwin"
    } else if cfg!(target_os = "linux") {
        "linux"
    } else if cfg!(target_os = "windows") {
        "win32"
    } else {
        std::env::consts::OS
    }
}

fn wsl_release(release: &str) -> bool {
    release.to_ascii_lowercase().contains("microsoft")
}

fn is_wsl() -> bool {
    cfg!(target_os = "linux")
        && std::fs::read_to_string("/proc/sys/kernel/osrelease")
            .is_ok_and(|release| wsl_release(&release))
}

fn platform_command() -> Option<CommandSpec> {
    let platform = current_platform();
    let wsl = platform == "linux" && is_wsl();
    inhibitor_command(platform, std::process::id(), wsl, |key| {
        std::env::var(key).ok()
    })
}

/// Whether the setting asks for a hold. Unreadable settings keep the
/// reference's startup default: on.
fn keep_awake_setting(settings: &Value) -> bool {
    settings
        .get("keepAwakeWhileAgentsWork")
        .and_then(Value::as_bool)
        .unwrap_or(true)
}

/// The reference queries active run statuses from
/// `orchestration_v2_projection_runs`; Ferrum keeps the same runs in its
/// store, updated before `RunSignal` is sent.
fn active_run_status(status: &str) -> bool {
    matches!(status, "preparing" | "starting" | "running")
}

fn has_active_run(store: &crate::Store) -> bool {
    store
        .threads
        .values()
        .any(|thread| thread.runs.iter().any(|run| active_run_status(&run.status)))
}

async fn wanted(state: &AppState) -> bool {
    let enabled = match state.settings.internal() {
        Ok(settings) => keep_awake_setting(&settings),
        Err(_) => true,
    };
    if !enabled {
        return false;
    }
    let store = state.store.read().await;
    has_active_run(&store)
}

/// The reference's `holdWhileWanted` grace bookkeeping: once a hold is wanted,
/// a false transition starts the 60 second release grace; a true transition
/// inside it cancels the release and keeps the same hold.
#[derive(Debug, Default, PartialEq, Eq)]
struct HoldWindow {
    holding: bool,
    release_at_ms: Option<u64>,
}

impl HoldWindow {
    fn observe(&mut self, wanted: bool, now_ms: u64, grace_ms: u64) -> bool {
        if wanted {
            self.holding = true;
            self.release_at_ms = None;
        } else if self.holding {
            let release = *self
                .release_at_ms
                .get_or_insert_with(|| now_ms.saturating_add(grace_ms));
            if now_ms >= release {
                self.holding = false;
                self.release_at_ms = None;
            }
        }
        self.holding
    }

    fn release_at_ms(&self) -> Option<u64> {
        self.release_at_ms
    }
}

fn next_backoff(current: Duration, max: Duration) -> Duration {
    current.saturating_mul(2).min(max)
}

#[derive(Default)]
struct HoldTask(Option<JoinHandle<()>>);

impl HoldTask {
    fn spawn(&mut self, command: CommandSpec, initial: Duration, max: Duration) {
        self.0 = Some(tokio::spawn(hold_loop(command, initial, max)));
    }

    fn is_running(&self) -> bool {
        self.0.as_ref().is_some_and(|task| !task.is_finished())
    }

    async fn stop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for HoldTask {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

async fn hold_loop(command: CommandSpec, initial: Duration, max: Duration) {
    let mut delay = initial;
    loop {
        let detail = hold_once(&command).await;
        tracing::warn!(detail = %detail, "keep-awake sleep inhibitor stopped");
        tokio::time::sleep(delay).await;
        delay = next_backoff(delay, max);
    }
}

async fn hold_once(command: &CommandSpec) -> String {
    let mut process = crate::login_shell::tokio_command(&command.program);
    process
        .args(&command.args)
        .stdin(match command.stdin {
            StdinMode::Ignore => Stdio::null(),
            StdinMode::Pipe => Stdio::piped(),
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(windows)]
    process.creation_flags(CREATE_NO_WINDOW);
    #[cfg(unix)]
    process.process_group(0);
    let mut child = match process.spawn() {
        Ok(child) => child,
        Err(_) => return "The sleep inhibitor could not start.".to_owned(),
    };
    #[cfg(windows)]
    let mut tree = ChildTree::attach_handle(child.raw_handle());
    #[cfg(not(windows))]
    let mut tree = ChildTree::attach_pid(child.id());
    // The WSL PowerShell hold ends when this pipe closes, which happens when
    // this future is cancelled and the child tree is stopped.
    let _stdin = child.stdin.take();
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    if let Some(stdout) = stdout {
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            if matches!(reader.read_line(&mut line).await, Ok(count) if count > 0) {
                tracing::info!("keep-awake holding sleep inhibitor");
            }
            let _ = tokio::io::copy(&mut reader, &mut tokio::io::sink()).await;
        });
    }
    let stderr_reader = tokio::spawn(async move {
        let mut bytes = Vec::new();
        if let Some(mut stderr) = stderr {
            let _ = stderr.read_to_end(&mut bytes).await;
        }
        bytes
    });
    let status = match child.wait().await {
        Ok(status) => status,
        Err(_) => {
            tree.terminate();
            let _ = child.wait().await;
            let _ = stderr_reader.await;
            return "The sleep inhibitor could not be waited for.".to_owned();
        }
    };
    tree.disarm();
    let stderr = tokio::time::timeout(Duration::from_millis(500), stderr_reader)
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();
    let stderr = String::from_utf8_lossy(&stderr);
    let stderr = stderr.trim();
    let code = status
        .code()
        .map_or_else(|| "signal".to_owned(), |code| code.to_string());
    if stderr.is_empty() {
        format!("The sleep inhibitor exited with code {code}.")
    } else {
        format!("The sleep inhibitor exited with code {code}: {stderr}")
    }
}

async fn sleep_until_release(release_at_ms: Option<u64>) {
    match release_at_ms {
        Some(at) => {
            let now = crate::platform::monotonic_ms();
            tokio::time::sleep(Duration::from_millis(at.saturating_sub(now))).await;
        }
        None => std::future::pending::<()>().await,
    }
}

async fn apply_wanted(
    state: &AppState,
    window: &mut HoldWindow,
    hold: &mut HoldTask,
    command: &CommandSpec,
    grace: Duration,
    initial: Duration,
    max: Duration,
) {
    let raw = wanted(state).await;
    let now = crate::platform::monotonic_ms();
    let grace_ms = u64::try_from(grace.as_millis()).unwrap_or(u64::MAX);
    if window.observe(raw, now, grace_ms) {
        if !hold.is_running() {
            hold.stop().await;
            hold.spawn(command.clone(), initial, max);
        }
    } else {
        hold.stop().await;
    }
}

async fn watch(
    state: Arc<AppState>,
    command: CommandSpec,
    grace: Duration,
    initial: Duration,
    max: Duration,
) {
    let mut signals = state.run_signals.subscribe();
    let mut settings = state.settings.subscribe();
    let mut window = HoldWindow::default();
    let mut hold = HoldTask::default();
    apply_wanted(
        &state,
        &mut window,
        &mut hold,
        &command,
        grace,
        initial,
        max,
    )
    .await;
    loop {
        let wake = window.release_at_ms();
        tokio::select! {
            signal = signals.recv() => match signal {
                Ok(_) | Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return,
            },
            change = settings.recv() => match change {
                Ok(_) | Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return,
            },
            _ = sleep_until_release(wake) => {}
        }
        apply_wanted(
            &state,
            &mut window,
            &mut hold,
            &command,
            grace,
            initial,
            max,
        )
        .await;
    }
}

/// Watch the setting and active runs until the server stops, holding the
/// platform's sleep inhibitor when both call for it.
pub(crate) async fn run(state: Arc<AppState>) {
    if !state.keep_awake.is_enabled() {
        return;
    }
    let Some(command) = platform_command() else {
        return;
    };
    watch(state, command, RELEASE_GRACE, INITIAL_BACKOFF, MAX_BACKOFF).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Instant;

    fn spec(program: &str, args: &[&str], stdin: StdinMode) -> CommandSpec {
        CommandSpec {
            program: program.into(),
            args: args.iter().map(|arg| (*arg).to_owned()).collect(),
            stdin,
        }
    }

    fn windows_env() -> impl Fn(&str) -> Option<String> {
        |key: &str| (key == "SystemRoot").then(|| r"D:\Win".to_owned())
    }

    #[test]
    fn platform_commands_match_the_reference_table() {
        assert_eq!(
            inhibitor_command("darwin", 4321, false, windows_env()).unwrap(),
            spec(
                "sh",
                &["-c", "echo && exec caffeinate -i -w \"$0\"", "4321"],
                StdinMode::Ignore
            )
        );
        assert_eq!(
            inhibitor_command("linux", 4321, false, windows_env()).unwrap(),
            spec(
                "systemd-inhibit",
                &[
                    "--what=sleep",
                    "--who=T3 Code",
                    "--why=Agents are working",
                    "--mode=block",
                    "sh",
                    "-c",
                    "echo && exec tail --pid=\"$0\" -f /dev/null",
                    "4321",
                ],
                StdinMode::Ignore
            )
        );
        assert_eq!(
            inhibitor_command("win32", 4321, false, windows_env()).unwrap(),
            spec(
                r"D:\Win\System32\WindowsPowerShell\v1.0\powershell.exe",
                &[
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    &format!("{WINDOWS_HOLD_SCRIPT}; Wait-Process -Id 4321"),
                ],
                StdinMode::Ignore
            )
        );
        assert_eq!(
            inhibitor_command("linux", 4321, true, windows_env()).unwrap(),
            spec(
                "powershell.exe",
                &[
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    &format!("{WINDOWS_HOLD_SCRIPT}; [void][Console]::In.ReadToEnd()"),
                ],
                StdinMode::Pipe
            )
        );
        assert_eq!(
            windows_powershell_path(|key| (key == "windir").then(|| r"C:\Win".into())),
            r"C:\Win\System32\WindowsPowerShell\v1.0\powershell.exe"
        );
        assert_eq!(
            windows_powershell_path(|_| None),
            r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe"
        );
        assert!(inhibitor_command("freebsd", 4321, false, windows_env()).is_none());
        assert!(wsl_release("5.15.153.1-microsoft-standard-WSL2\n"));
        assert!(!wsl_release("6.8.0-generic"));
    }

    #[test]
    fn active_run_statuses_match_the_reference() {
        for status in ["preparing", "starting", "running"] {
            assert!(active_run_status(status), "{status}");
        }
        for status in ["queued", "waiting", "completed", "failed", "cancelled"] {
            assert!(!active_run_status(status), "{status}");
        }
        let thread = |status: &str| -> crate::Thread {
            serde_json::from_value(json!({
                "id": "t1", "project_id": "p1", "title": "T", "cwd": "/tmp",
                "status": "running", "messages": [],
                "runs": [{
                    "id": "00000000-0000-0000-0000-000000000001",
                    "thread_id": "t1", "provider": "codex", "status": status,
                    "started_at": 1, "finished_at": null, "error": null
                }],
                "created_at": 1, "archived": false, "settled": false,
                "snoozed_until": null, "pinned": false, "unread": false, "tags": []
            }))
            .unwrap()
        };
        let mut store = crate::Store::default();
        store.threads.insert("t1".into(), thread("running"));
        assert!(has_active_run(&store));
        store.threads.insert("t1".into(), thread("waiting"));
        assert!(!has_active_run(&store));
    }

    #[test]
    fn setting_defaults_on_and_follows_the_boolean() {
        assert!(keep_awake_setting(&json!({})));
        assert!(keep_awake_setting(
            &json!({"keepAwakeWhileAgentsWork": true})
        ));
        assert!(!keep_awake_setting(
            &json!({"keepAwakeWhileAgentsWork": false})
        ));
    }

    #[test]
    fn hold_window_keeps_one_hold_through_a_short_gap_and_releases_after_grace() {
        let grace = RELEASE_GRACE.as_millis() as u64;
        let mut window = HoldWindow::default();
        assert!(!window.observe(false, 0, grace));
        assert!(window.observe(true, 1_000, grace));
        assert_eq!(window.release_at_ms(), None);

        // A gap shorter than 60 seconds keeps the same hold.
        assert!(window.observe(false, 2_000, grace));
        assert_eq!(window.release_at_ms(), Some(2_000 + grace));
        assert!(window.observe(false, 30_000, grace));
        assert_eq!(window.release_at_ms(), Some(2_000 + grace));
        assert!(window.observe(true, 31_000, grace));
        assert_eq!(window.release_at_ms(), None);

        // A second gap starts a fresh grace.
        assert!(window.observe(false, 32_000, grace));
        assert_eq!(window.release_at_ms(), Some(32_000 + grace));
        assert!(window.observe(false, 32_000 + grace - 1, grace));
        assert!(!window.observe(false, 32_000 + grace, grace));
        assert_eq!(window.release_at_ms(), None);
    }

    #[test]
    fn retry_backoff_starts_at_five_seconds_doubles_and_caps_at_ten_minutes() {
        assert_eq!(INITIAL_BACKOFF, Duration::from_secs(5));
        assert_eq!(MAX_BACKOFF, Duration::from_secs(600));
        let mut delay = INITIAL_BACKOFF;
        let delays: Vec<u64> = (0..10)
            .map(|_| {
                let current = delay.as_secs();
                delay = next_backoff(delay, MAX_BACKOFF);
                current
            })
            .collect();
        assert_eq!(delays, vec![5, 10, 20, 40, 80, 160, 320, 600, 600, 600]);
    }

    #[test]
    fn keep_awake_is_disabled_by_default_and_can_be_enabled() {
        let keep_awake = KeepAwake::default();
        assert!(!keep_awake.is_enabled());
        keep_awake.enable();
        assert!(keep_awake.is_enabled());
    }

    #[tokio::test]
    async fn app_state_leaves_keep_awake_off_until_enabled() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        assert!(!state.keep_awake.is_enabled());
        state.enable_keep_awake();
        assert!(state.keep_awake.is_enabled());
    }

    #[cfg(unix)]
    fn thread_with_run_status(status: &str) -> crate::Thread {
        serde_json::from_value(json!({
            "id": "t1", "project_id": "p1", "title": "T", "cwd": "/tmp",
            "status": "running", "messages": [],
            "runs": [{
                "id": "00000000-0000-0000-0000-000000000001",
                "thread_id": "t1", "provider": "codex", "status": status,
                "started_at": 1, "finished_at": null, "error": null
            }],
            "created_at": 1, "archived": false, "settled": false,
            "snoozed_until": null, "pinned": false, "unread": false, "tags": []
        }))
        .unwrap()
    }

    #[cfg(unix)]
    async fn wait_until_gone_async(pid: i32) {
        for _ in 0..100 {
            // SAFETY: kill(2) with signal 0 only checks whether the pid exists.
            if unsafe { libc::kill(pid, 0) } != 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("process {pid} survived");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn watch_holds_while_a_run_is_active_and_releases_after_grace() {
        use crate::control_state::RunSignal;
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("inhibitor.pid");
        let script = dir.path().join("hold.sh");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho $$ > '{}'\necho ready\nexec sleep 30\n",
                pid_file.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
        let command = CommandSpec {
            program: script.to_string_lossy().into_owned(),
            args: Vec::new(),
            stdin: StdinMode::Ignore,
        };
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        state
            .store
            .write()
            .await
            .threads
            .insert("t1".into(), thread_with_run_status("running"));
        let task = tokio::spawn(watch(
            state.clone(),
            command,
            Duration::from_millis(80),
            Duration::from_millis(10),
            Duration::from_millis(20),
        ));
        let started = Instant::now();
        while !pid_file.exists() {
            assert!(started.elapsed() < Duration::from_secs(5));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let pid: i32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(unsafe { libc::kill(pid, 0) }, 0);

        state
            .store
            .write()
            .await
            .threads
            .insert("t1".into(), thread_with_run_status("completed"));
        let _ = state.run_signals.send(RunSignal::Changed("t1".into()));
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(unsafe { libc::kill(pid, 0) }, 0, "released before grace");
        wait_until_gone_async(pid).await;

        task.abort();
        let _ = task.await;
    }

    #[cfg(unix)]
    fn wait_until_gone(pid: i32) {
        for _ in 0..100 {
            // SAFETY: kill(2) with signal 0 only checks whether the pid exists.
            if unsafe { libc::kill(pid, 0) } != 0 {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("process {pid} survived");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hold_loop_retries_after_the_inhibitor_exits() {
        let dir = tempfile::tempdir().unwrap();
        let count = dir.path().join("count");
        let script = dir.path().join("hold.sh");
        std::fs::write(
            &script,
            format!("#!/bin/sh\necho x >> '{}'\nexit 1\n", count.display()),
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
        let command = CommandSpec {
            program: script.to_string_lossy().into_owned(),
            args: Vec::new(),
            stdin: StdinMode::Ignore,
        };
        let task = tokio::spawn(hold_loop(
            command,
            Duration::from_millis(10),
            Duration::from_millis(20),
        ));
        let started = Instant::now();
        loop {
            if std::fs::read_to_string(&count)
                .map(|text| text.lines().count() >= 3)
                .unwrap_or(false)
            {
                break;
            }
            assert!(started.elapsed() < Duration::from_secs(5));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        task.abort();
        let _ = task.await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn aborting_the_hold_task_kills_the_inhibitor_tree() {
        let dir = tempfile::tempdir().unwrap();
        let parent_pid = dir.path().join("parent.pid");
        let child_pid = dir.path().join("child.pid");
        let script = dir.path().join("hold.sh");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho $$ > '{}'; sleep 30 & echo $! > '{}'; wait\n",
                parent_pid.display(),
                child_pid.display()
            ),
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
        let command = CommandSpec {
            program: script.to_string_lossy().into_owned(),
            args: Vec::new(),
            stdin: StdinMode::Ignore,
        };
        let task = tokio::spawn(hold_loop(
            command,
            Duration::from_secs(60),
            Duration::from_secs(60),
        ));
        let started = Instant::now();
        while !parent_pid.exists() || !child_pid.exists() {
            assert!(started.elapsed() < Duration::from_secs(5));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let parent: i32 = std::fs::read_to_string(&parent_pid)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let child: i32 = std::fs::read_to_string(&child_pid)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        task.abort();
        let _ = task.await;
        wait_until_gone(parent);
        wait_until_gone(child);
    }
}

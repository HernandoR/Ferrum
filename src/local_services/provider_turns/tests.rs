//! Provider turns against fake CLIs that replay recorded Codex app-server and
//! Claude Code stream-json transcripts (`tests/fixtures/providers`).
use super::*;
use crate::workspace::provider::{
    McpServer, ProviderMcpServer, ProviderTurn, TurnStatus, ACP_REGISTRY, ANTIGRAVITY,
    CLAUDE_AGENT, FX, GROK, KIRO, OPENCODE, PI,
};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

static TEST_SERVERS: std::sync::LazyLock<std::sync::Arc<ProviderProcesses>> =
    std::sync::LazyLock::new(Default::default);

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/providers")
}

#[cfg(unix)]
fn shell_quote(path: &Path) -> String {
    format!("'{}'", path.display().to_string().replace('\'', "'\"'\"'"))
}

#[cfg(unix)]
fn python3() -> PathBuf {
    let path = std::env::var_os("PATH").expect("PATH");
    std::env::split_paths(&path)
        .map(|dir| dir.join("python3"))
        .find(|candidate| candidate.is_file())
        .expect("python3 on PATH")
}

/// A fake Claude CLI that plays the shared `fake_cli.py` fixtures.
#[cfg(unix)]
fn install_fake_claude(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(
        path,
        format!(
            "#!/bin/sh\nexec {} {} \"$@\"\n",
            shell_quote(&python3()),
            shell_quote(&fixtures().join("fake_cli.py")),
        ),
    )
    .unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[cfg(unix)]
fn turn_launch_path(log: &Path) -> String {
    let launches = std::fs::read_to_string(format!("{}.launch", log.display())).unwrap();
    let launch: Value = serde_json::from_str(launches.lines().next().unwrap()).unwrap();
    launch["env"]["PATH"].as_str().unwrap().to_owned()
}

/// A turn of `driver` run by the fake CLI playing `scenario`. The fake logs
/// what it receives to `log`.
fn fake_spec(driver: &str, scenario: &str, log: &Path, resume: Option<&str>) -> TurnSpec {
    TurnSpec {
        prompt: "Say hello".into(),
        cwd: std::env::temp_dir().display().to_string(),
        env: vec![
            (
                "FAKE_PROVIDER_SCENARIO".into(),
                fixtures().join(scenario).display().to_string(),
            ),
            ("FAKE_PROVIDER_LOG".into(), log.display().to_string()),
        ],
        provider: Some(ProviderTurn {
            driver: driver.into(),
            binary_path: fixtures().join("fake_cli.py").display().to_string(),
            resume: resume.map(str::to_owned),
            // Each turn its own thread: a thread keeps its ACP agent (and what
            // a Stop left) for its next turn, across the tests' shared processes.
            app_thread_id: format!("thread:{scenario}:{}", log.display()),
            ..ProviderTurn::default()
        }),
        ..TurnSpec::default()
    }
}

async fn collect(mut events: mpsc::UnboundedReceiver<TurnEvent>) -> (Vec<ProviderEvent>, TurnExit) {
    let mut provider = vec![];
    let deadline = std::time::Duration::from_secs(120);
    loop {
        match tokio::time::timeout(deadline, events.recv()).await {
            Ok(Some(TurnEvent::Provider(event))) => provider.push(event),
            Ok(Some(TurnEvent::Exited(exit))) => return (provider, exit),
            Ok(Some(other)) => panic!("unexpected event {other:?}"),
            Ok(None) => panic!("the turn ended without exiting"),
            Err(_) => panic!("the turn timed out; events so far: {provider:#?}"),
        }
    }
}

async fn run(spec: TurnSpec) -> (Vec<ProviderEvent>, TurnExit) {
    let (_cancel, cancelled) = oneshot::channel();
    collect(start(spec, cancelled, TEST_SERVERS.clone()).unwrap()).await
}

fn received(log: &Path) -> Vec<Value> {
    std::fs::read_to_string(log)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

fn terminal(events: &[ProviderEvent]) -> (TurnStatus, Option<ProviderFailure>) {
    match events.last() {
        Some(ProviderEvent::TurnTerminal {
            status, failure, ..
        }) => (*status, failure.clone()),
        other => panic!("the last event is not terminal: {other:?}"),
    }
}

fn items<'a>(
    events: &'a [ProviderEvent],
    kind: &str,
) -> Vec<&'a crate::workspace::provider::ProviderItem> {
    events
        .iter()
        .filter_map(|event| match event {
            ProviderEvent::TurnItem { item } if item.kind == kind => Some(item),
            _ => None,
        })
        .collect()
}

fn final_text(events: &[ProviderEvent]) -> String {
    items(events, "assistant_message")
        .into_iter()
        .rev()
        .find(|item| item.status == "completed")
        .and_then(|item| item.fields["text"].as_str())
        .unwrap_or_default()
        .to_owned()
}

fn native_thread(events: &[ProviderEvent]) -> (String, bool) {
    events
        .iter()
        .find_map(|event| match event {
            ProviderEvent::ProviderThread {
                native_thread_id,
                resumed,
                ..
            } => Some((native_thread_id.clone(), *resumed)),
            _ => None,
        })
        .expect("the turn names its native thread")
}

#[tokio::test]
async fn codex_turn_streams_text_tool_calls_and_usage() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(CODEX, "codex_turn.json", &log, None)).await;
    assert!(exit.success && !exit.cancelled, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let (thread, resumed) = native_thread(&events);
    assert!(!thread.is_empty() && !resumed);
    assert!(events.iter().any(|e| matches!(
        e,
        ProviderEvent::ProviderTurn {
            native_turn_id: Some(_),
            status: TurnStatus::Running,
            ..
        }
    )));
    assert!(events
        .iter()
        .any(|e| matches!(e, ProviderEvent::TurnItemDelta { .. })));
    assert!(!final_text(&events).is_empty());
    let command = items(&events, "command_execution");
    let done = command
        .iter()
        .find(|item| item.status == "completed")
        .expect("a finished command");
    assert!(done.fields["output"]
        .as_str()
        .is_some_and(|o| !o.is_empty()));
    assert_eq!(done.fields["exitCode"], 0);
    assert!(items(&events, "file_change")
        .iter()
        .any(|item| item.status == "completed"));
    assert!(events
        .iter()
        .any(|e| matches!(e, ProviderEvent::Usage { usage } if usage.output_tokens > 0)));
    let sent = received(&log);
    let methods: Vec<&str> = sent.iter().filter_map(|m| m["method"].as_str()).collect();
    assert_eq!(
        &methods[..4],
        ["initialize", "initialized", "thread/start", "turn/start"]
    );
    let turn_start = sent.iter().find(|m| m["method"] == "turn/start").unwrap();
    assert_eq!(turn_start["params"]["input"][0]["text"], "Say hello");
    assert_eq!(
        turn_start["params"]["sandboxPolicy"],
        json!({"type":"dangerFullAccess"})
    );
}

#[tokio::test]
async fn codex_turn_resumes_the_native_thread() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(
        CODEX,
        "codex_resume.json",
        &log,
        Some("thr_saved"),
    ))
    .await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(native_thread(&events), ("thr_saved".into(), true));
    let resume = received(&log)
        .into_iter()
        .find(|m| m["method"] == "thread/resume")
        .expect("the turn resumed the thread");
    assert_eq!(resume["params"]["threadId"], "thr_saved");
}

#[tokio::test]
async fn codex_turn_starts_over_when_the_thread_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(
        CODEX,
        "codex_resume_missing.json",
        &log,
        Some("thr_gone"),
    ))
    .await;
    assert!(exit.success, "{exit:?}");
    let (thread, resumed) = native_thread(&events);
    assert!(thread != "thr_gone" && !resumed);
}

/// Run `scenario` with `turn_id`, answering its first runtime request with
/// `answer` once it opens; the request and the CLI's log.
async fn answered_turn(
    driver: &str,
    scenario: &str,
    turn_id: &str,
    runtime_mode: &str,
    answer: impl FnOnce(
        &crate::workspace::provider::RuntimeRequestOpen,
    ) -> crate::workspace::provider::RuntimeResponse,
) -> (
    crate::workspace::provider::RuntimeRequestOpen,
    Vec<Value>,
    TurnExit,
) {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(driver, scenario, &log, None);
    spec.turn_id = turn_id.into();
    spec.provider.as_mut().unwrap().runtime_mode = runtime_mode.into();
    let (_cancel, cancelled) = oneshot::channel();
    let mut events = start(spec, cancelled, TEST_SERVERS.clone()).unwrap();
    let request = loop {
        match events.recv().await.expect("the turn waits for an answer") {
            TurnEvent::Provider(ProviderEvent::RuntimeRequestOpened { request }) => break request,
            TurnEvent::Exited(exit) => panic!("the turn ended without asking: {exit:?}"),
            _ => {}
        }
    };
    // Nothing answers the CLI until the user does.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !received(&log).iter().any(|m| m["id"].is_string()
            && m.get("method").is_none()
            && m.get("type").is_none()
            || m["type"] == "control_response" && m["response"]["request_id"] == "perm-1"
            || m["type"] == "extension_ui_response"),
        "the request was answered before the user answered it"
    );
    assert!(respond(turn_id, answer(&request)));
    let (_, exit) = collect(events).await;
    (request, received(&log), exit)
}

#[tokio::test]
async fn codex_turn_waits_for_the_users_approval() {
    let (request, log, exit) = answered_turn(
        CODEX,
        "codex_approval.json",
        "turn-codex-approval",
        "approval-required",
        |request| crate::workspace::provider::RuntimeResponse {
            id: request.id.clone(),
            decision: Some("decline".into()),
            ..Default::default()
        },
    )
    .await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(
        (request.kind.as_str(), request.native_request_id.as_str()),
        ("command", "call_1")
    );
    assert_eq!(request.fields["prompt"], "touch x");
    let answer = log
        .iter()
        .find(|m| m["id"] == "approval-1" && m.get("result").is_some())
        .expect("the approval was answered");
    assert_eq!(answer["result"]["decision"], "decline");
}

/// Full access accepts Codex's command approvals without asking (#40773).
#[tokio::test]
async fn codex_full_access_accepts_commands_itself() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CODEX, "codex_approval.json", &log, None);
    spec.turn_id = "turn-codex-full-access".into();
    spec.provider.as_mut().unwrap().runtime_mode = "full-access".into();
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert!(!events
        .iter()
        .any(|event| matches!(event, ProviderEvent::RuntimeRequestOpened { .. })));
    let log = received(&log);
    let answer = log
        .iter()
        .find(|m| m["id"] == "approval-1" && m.get("result").is_some())
        .expect("the approval was answered");
    assert_eq!(answer["result"]["decision"], "accept");
    let turn = log.iter().find(|m| m["method"] == "turn/start").unwrap();
    assert_eq!(turn["params"]["sandboxPolicy"]["type"], "dangerFullAccess");
}

#[tokio::test]
async fn codex_turn_asks_the_users_question() {
    let (request, log, exit) = answered_turn(
        CODEX,
        "codex_user_input.json",
        "turn-codex-question",
        "approval-required",
        |request| crate::workspace::provider::RuntimeResponse {
            id: request.id.clone(),
            answers: Some(json!({"color": "Blue"})),
            ..Default::default()
        },
    )
    .await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(request.kind, "user_input");
    let answer = log.iter().find(|m| m["id"] == "input-1").unwrap();
    assert_eq!(
        answer["result"],
        json!({"answers": {"color": {"answers": ["Blue"]}}})
    );
    let turn = log.iter().find(|m| m["method"] == "turn/start").unwrap();
    assert_eq!(turn["params"]["approvalPolicy"], "untrusted");
}

#[tokio::test]
async fn claude_turn_waits_for_the_users_approval() {
    let (request, log, exit) = answered_turn(
        CLAUDE_AGENT,
        "claude_approval.json",
        "turn-claude-approval",
        "full-access",
        |request| crate::workspace::provider::RuntimeResponse {
            id: request.id.clone(),
            decision: Some("acceptForSession".into()),
            ..Default::default()
        },
    )
    .await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(request.fields["fullAccessOverride"], "provider_check");
    let answer = log
        .iter()
        .find(|m| m["type"] == "control_response" && m["response"]["request_id"] == "perm-1")
        .unwrap();
    let result = &answer["response"]["response"];
    assert_eq!(result["behavior"], "allow");
    assert_eq!(result["updatedPermissions"][0]["destination"], "session");
}

#[tokio::test]
async fn codex_turn_cancel_interrupts_the_turn() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (cancel, cancelled) = oneshot::channel();
    let mut events = start(
        fake_spec(CODEX, "codex_interrupt.json", &log, None),
        cancelled,
        TEST_SERVERS.clone(),
    )
    .unwrap();
    // Cancel once the turn is running.
    let mut seen = vec![];
    while let Some(event) = events.recv().await {
        let running = matches!(
            event,
            TurnEvent::Provider(ProviderEvent::ProviderTurn { .. })
        );
        seen.push(event);
        if running {
            break;
        }
    }
    cancel.send(()).unwrap();
    let (rest, exit) = collect(events).await;
    assert!(exit.cancelled && !exit.success, "{exit:?}");
    assert_eq!(terminal(&rest), (TurnStatus::Interrupted, None));
    assert!(received(&log)
        .iter()
        .any(|m| m["method"] == "turn/interrupt"));
}

#[tokio::test]
async fn codex_turn_reports_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(CODEX, "codex_crash.json", &log, None)).await;
    assert!(!exit.success && !exit.cancelled);
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    let failure = failure.unwrap();
    assert_eq!(failure.class, "unknown");
    assert_eq!(
        failure.message,
        "The provider event stream closed unexpectedly: the provider process exited with code 3. Check the server logs for the provider's output, then retry the turn."
    );
}

#[tokio::test]
async fn codex_turn_reports_a_failed_turn() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, _) = run(fake_spec(CODEX, "codex_failed.json", &log, None)).await;
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    let failure = failure.unwrap();
    assert_eq!(failure.class, "usage_limit");
    assert_eq!(failure.message, "You've hit your usage limit.");
}

#[tokio::test]
async fn codex_retry_shows_then_recovers_when_output_resumes() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, _) = run(fake_spec(CODEX, "codex_retry_recovers.json", &log, None)).await;
    let retries = items(&events, "error");
    let shown: Vec<_> = retries
        .iter()
        .map(|item| {
            (
                item.id.as_str(),
                item.status.as_str(),
                item.fields["retry"].clone(),
            )
        })
        .collect();
    let retry = |attempt: u64| json!({"attempt": attempt, "maxAttempts": 5, "retryDelayMs": null});
    assert_eq!(
        shown,
        [
            ("terminal-failure", "running", retry(1)),
            ("terminal-failure", "running", retry(2)),
            ("terminal-failure", "completed", retry(2)),
        ]
    );
    assert_eq!(
        retries[0].fields["failure"],
        json!({"class": "transport_error", "message": "The response stream disconnected.",
            "code": "responseStreamDisconnected", "retryable": true})
    );
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
}

#[tokio::test]
async fn codex_retry_that_fails_ends_the_turn_with_codexs_error() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, _) = run(fake_spec(CODEX, "codex_retry_fails.json", &log, None)).await;
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    let failure = failure.unwrap();
    assert_eq!(failure.class, "transport_error");
    assert_eq!(failure.code.as_deref(), Some("responseStreamDisconnected"));
    assert_eq!(
        failure.message,
        "stream disconnected before completion: Connection lost."
    );
    // The retry, still open, ends with the turn: it is the turn's failure row.
    let closing = match events.last() {
        Some(ProviderEvent::TurnTerminal { closing, .. }) => closing,
        _ => unreachable!(),
    };
    assert!(closing.iter().any(|event| matches!(event,
        ProviderEvent::TurnItem { item } if item.kind == "error" && item.status == "failed")));
}

#[tokio::test]
async fn codex_retry_that_outlasts_its_budget_fails_and_stops_the_turn() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CODEX, "codex_retry_stall.json", &log, None);
    spec.env
        .push(("TEST_PROVIDER_RETRY_BUDGET_MS".into(), "1500".into()));
    let started = std::time::Instant::now();
    let (events, _) = run(spec).await;
    // The budget counts from the first notice; the second does not extend it.
    assert!(started.elapsed() < std::time::Duration::from_secs(20));
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    let failure = failure.unwrap();
    // Its last attempt got a 429, so it is a usage limit, as the reference
    // reports retries that ran out on one.
    assert_eq!(failure.class, "usage_limit");
    assert_eq!(failure.code.as_deref(), Some("responseStreamDisconnected"));
    assert_eq!(
        failure.message,
        "exceeded retry limit, last status: 429 Too Many Requests"
    );
    assert_eq!(failure.retryable, Some(false));
    assert_eq!(
        failure.reset_at.as_deref(),
        Some("2026-11-21T05:46:40.000Z")
    );
    assert!(received(&log)
        .iter()
        .any(|m| m["method"] == "turn/interrupt"));
    assert_eq!(items(&events, "error")[1].fields["retry"]["attempt"], 2);
}

#[tokio::test]
async fn missing_clis_fail_with_the_reference_errors() {
    for (driver, message) in [
        (CODEX, "Failed to spawn Codex App Server process for command: /nonexistent/codex app-server"),
        (CLAUDE_AGENT, "Claude Code process exited with code 127 before it started. Check the server logs for the provider's output, then retry the turn."),
    ] {
        let spec = TurnSpec {
            prompt: "hi".into(),
            cwd: "/".into(),
            provider: Some(ProviderTurn {
                driver: driver.into(),
                binary_path: "/nonexistent/codex".into(),
                ..ProviderTurn::default()
            }),
            ..TurnSpec::default()
        };
        let (events, exit) = run(spec).await;
        assert!(!exit.success);
        let (status, failure) = terminal(&events);
        assert_eq!(status, TurnStatus::Failed);
        assert_eq!(failure.unwrap().message, message);
    }
}

#[tokio::test]
async fn a_turn_in_a_missing_folder_says_the_folder_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().join("gone").to_string_lossy().into_owned();
    for driver in [CODEX, CLAUDE_AGENT] {
        let spec = TurnSpec {
            prompt: "hi".into(),
            cwd: cwd.clone(),
            provider: Some(ProviderTurn {
                driver: driver.into(),
                ..ProviderTurn::default()
            }),
            ..TurnSpec::default()
        };
        let (events, exit) = run(spec).await;
        assert!(!exit.success);
        let (status, failure) = terminal(&events);
        assert_eq!(status, TurnStatus::Failed);
        assert_eq!(
            failure.unwrap().message,
            format!("This thread's workspace folder no longer exists or is not a directory: {cwd}. Restore the folder at this path before retrying.")
        );
    }
}

#[tokio::test]
async fn codex_lists_every_page_of_its_models() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let models = super::list_models(fake_spec(CODEX, "codex_models.json", &log, None))
        .await
        .unwrap();
    let slugs: Vec<_> = models
        .iter()
        .map(|m| m["model"].as_str().unwrap())
        .collect();
    assert_eq!(slugs, ["gpt-6-luna", "gpt-5.6-sol"]);
    let requests = received(&log);
    let pages: Vec<_> = requests
        .iter()
        .filter(|m| m["method"] == "model/list")
        .map(|m| m["params"].clone())
        .collect();
    assert_eq!(pages, [json!({}), json!({"cursor": "page-2"})]);
}

#[tokio::test]
async fn claude_turn_streams_text_tool_calls_and_usage() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(CLAUDE_AGENT, "claude_turn.json", &log, None)).await;
    assert!(exit.success && !exit.cancelled, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let (session, resumed) = native_thread(&events);
    assert!(!session.is_empty() && !resumed);
    assert!(events
        .iter()
        .any(|e| matches!(e, ProviderEvent::TurnItemDelta { .. })));
    assert!(!final_text(&events).is_empty());
    let command = items(&events, "command_execution");
    let done = command
        .iter()
        .find(|item| item.status == "completed")
        .expect("a finished command");
    assert!(done.fields["output"]
        .as_str()
        .is_some_and(|o| !o.is_empty()));
    assert!(items(&events, "file_change")
        .iter()
        .any(|item| item.status == "completed"));
    assert!(events
        .iter()
        .any(|e| matches!(e, ProviderEvent::Usage { usage } if usage.output_tokens > 0)));
    let prompt = received(&log)
        .into_iter()
        .find(|m| m["type"] == "user")
        .unwrap();
    // A plain prompt goes as a string, and counts against the attachment budget.
    assert_eq!(prompt["message"]["content"], "Say hello");
    assert!(events.iter().any(|e| matches!(
        e,
        ProviderEvent::PromptDelivered {
            bytes: 11,
            pages: 0
        }
    )));
    // The last call's usage, with its prompt cache lifetime, and the turn's totals.
    let last = events
        .iter()
        .rev()
        .find_map(|e| match e {
            ProviderEvent::Usage { usage } => Some(usage.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(last.prompt_cache_ttl_ms, Some(3_600_000));
    assert!(last.prompt_cache_expires_at.is_some());
    let turn = events
        .iter()
        .find_map(|e| match e {
            ProviderEvent::TurnUsage { usage } => Some(usage.clone()),
            _ => None,
        })
        .expect("the turn's usage");
    assert_eq!(turn["usageStatus"], "complete");
    assert!(events
        .iter()
        .any(|e| matches!(e, ProviderEvent::ProviderTurn { model: Some(_), .. })));
    let args = std::fs::read_to_string(dir.path().join("in.jsonl.args")).unwrap();
    assert!(
        args.contains("--permission-mode=bypassPermissions"),
        "{args}"
    );
    assert!(!args.contains("--resume"), "{args}");
    // The Read tool is titled as the reference titles it.
    assert!(items(&events, "dynamic_tool").iter().any(|item| item
        .title
        .as_deref()
        .is_some_and(|t| t.starts_with("Read /"))));
    // A new session's id is chosen before the CLI starts and named first.
    let (first, _) = native_thread(&events);
    assert!(args.contains(&format!("--session-id={first}")), "{args}");
}

fn saved_claude_session(spec: &mut TurnSpec, home: &Path, session: &str) {
    let project = home.join("projects/-workspace");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::write(
        project.join(format!("{session}.jsonl")),
        r#"{"type":"user","message":{}}"#,
    )
    .unwrap();
    spec.env
        .push(("CLAUDE_CONFIG_DIR".into(), home.display().to_string()));
}

#[tokio::test]
async fn claude_turn_resumes_the_native_session() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CLAUDE_AGENT, "claude_resume.json", &log, Some("sess-saved"));
    saved_claude_session(&mut spec, dir.path(), "sess-saved");
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(native_thread(&events), ("sess-saved".into(), true));
    let args = std::fs::read_to_string(dir.path().join("in.jsonl.args")).unwrap();
    assert!(args.contains("--resume=sess-saved"), "{args}");
}

/// The text of the first prompt the fake CLI logged in `log`.
fn first_prompt(log: &Path) -> Value {
    received(log)
        .into_iter()
        .find(|m| m["type"] == "user")
        .map(|m| m["message"]["content"].clone())
        .unwrap_or(Value::Null)
}

#[tokio::test]
async fn claude_turn_fails_when_the_session_is_gone_and_the_next_one_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let session = format!("sess-gone-{}", uuid::Uuid::new_v4());
    // The scenario refuses any `--resume`, then plays a fresh turn.
    let log = dir.path().join("first.jsonl");
    let mut spec = fake_spec(
        CLAUDE_AGENT,
        "claude_resume_missing.json",
        &log,
        Some(&session),
    );
    saved_claude_session(&mut spec, dir.path(), &session);
    spec.provider.as_mut().unwrap().recovery_prompt = Some("Recovered\n\nHello".into());
    let (events, exit) = run(spec).await;
    // As the reference's ClaudeConversationNotFoundError, the turn fails.
    assert!(!exit.success, "{exit:?}");
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    assert!(failure
        .unwrap()
        .message
        .starts_with("Claude Code could not find this conversation to resume."));
    // The next turn starts a fresh session with the recovered context.
    let log = dir.path().join("second.jsonl");
    let mut spec = fake_spec(
        CLAUDE_AGENT,
        "claude_resume_missing.json",
        &log,
        Some(&session),
    );
    saved_claude_session(&mut spec, dir.path(), &session);
    spec.provider.as_mut().unwrap().recovery_prompt = Some("Recovered\n\nHello".into());
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    let (fresh, resumed) = native_thread(&events);
    assert!(fresh != session && !resumed);
    let args = std::fs::read_to_string(dir.path().join("second.jsonl.args")).unwrap();
    assert!(!args.contains("--resume"), "{args}");
    assert_eq!(first_prompt(&log), json!("Recovered\n\nHello"));
}

#[tokio::test]
async fn claude_turn_recovers_a_session_whose_transcript_holds_no_conversation() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("claude-home");
    let project = home.join("projects").join("-workspace");
    std::fs::create_dir_all(&project).unwrap();
    let empty = format!("sess-empty-{}", uuid::Uuid::new_v4());
    std::fs::write(
        project.join(format!("{empty}.jsonl")),
        "{\"type\":\"summary\",\"summary\":\"Fixture\"}\n",
    )
    .unwrap();
    let saved = format!("sess-saved-{}", uuid::Uuid::new_v4());
    std::fs::write(
        project.join(format!("{saved}.jsonl")),
        "{\"type\":\"summary\"}\n{\"type\":\"user\",\"message\":{}}\n",
    )
    .unwrap();
    let turn = |name: &str, session: &str| {
        let log = dir.path().join(name);
        let mut spec = fake_spec(
            CLAUDE_AGENT,
            "claude_resume_missing.json",
            &log,
            Some(session),
        );
        spec.env
            .push(("CLAUDE_CONFIG_DIR".into(), home.display().to_string()));
        spec.provider.as_mut().unwrap().recovery_prompt = Some("Recovered\n\nHello".into());
        (spec, log)
    };
    let (spec, log) = turn("empty.jsonl", &empty);
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    let (fresh, resumed) = native_thread(&events);
    assert!(fresh != empty && !resumed);
    assert_eq!(first_prompt(&log), json!("Recovered\n\nHello"));
    // A transcript with a conversation is resumed (the scenario refuses it).
    let (spec, _) = turn("saved.jsonl", &saved);
    let (_, exit) = run(spec).await;
    assert!(!exit.success, "{exit:?}");
    let args = std::fs::read_to_string(dir.path().join("saved.jsonl.args")).unwrap();
    assert!(args.contains(&format!("--resume={saved}")), "{args}");
}

#[tokio::test]
async fn claude_turn_cancel_interrupts_the_turn() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (cancel, cancelled) = oneshot::channel();
    let mut events = start(
        fake_spec(CLAUDE_AGENT, "claude_interrupt.json", &log, None),
        cancelled,
        TEST_SERVERS.clone(),
    )
    .unwrap();
    while let Some(event) = events.recv().await {
        if matches!(
            event,
            TurnEvent::Provider(ProviderEvent::ProviderTurn { .. })
        ) {
            break;
        }
    }
    cancel.send(()).unwrap();
    let (rest, exit) = collect(events).await;
    assert!(exit.cancelled && !exit.success, "{exit:?}");
    assert_eq!(terminal(&rest), (TurnStatus::Interrupted, None));
    assert!(received(&log)
        .iter()
        .any(|m| m["type"] == "control_request" && m["request"]["subtype"] == "interrupt"));
}

#[tokio::test]
async fn claude_turn_reports_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(CLAUDE_AGENT, "claude_crash.json", &log, None)).await;
    assert!(!exit.success && !exit.cancelled);
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    let failure = failure.unwrap();
    assert_eq!(failure.message, "Claude Code process exited with code 1.");
    assert_eq!(failure.code.as_deref(), Some("process_exited_nonzero"));
}

#[tokio::test]
async fn claude_refusing_full_access_as_root_says_why() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(
        CLAUDE_AGENT,
        "claude_root_refusal.json",
        &log,
        None,
    ))
    .await;
    assert!(!exit.success && !exit.cancelled);
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    let failure = failure.unwrap();
    assert_eq!(
        failure.message,
        "Claude Code process exited with code 1 before it started. Claude Code refuses Full access when the server runs as root. Choose Approval required or Auto-accept edits for this thread, or, if this machine is a sandbox, set IS_SANDBOX=1 in the Claude provider's environment, then retry the turn."
    );
    assert_eq!(failure.code.as_deref(), Some("process_exited_nonzero"));
}

#[test]
fn claude_startup_causes_are_read_from_stderr() {
    use super::ClaudeStartupCause::*;
    for (stderr, cause) in [
        ("--dangerously-skip-permissions cannot be used with root/sudo privileges for security reasons", RootBypassRefused),
        ("Error: EPERM: operation not permitted, scandir '/Users/me/Desktop'", AccessDenied),
        ("Operation not permitted", AccessDenied),
        ("Error: something broke", Unknown),
    ] {
        assert_eq!(super::ClaudeStartupCause::from_stderr(stderr), cause, "{stderr}");
    }
}

/// Runs a real CLI; set `T3_LIVE_PROVIDER` to `codex` or `claudeAgent` and
/// `T3_LIVE_BINARY` to the program. Never run in CI: it calls a paid model.
#[tokio::test]
#[ignore]
async fn live_provider_turn() {
    let driver = std::env::var("T3_LIVE_PROVIDER").unwrap();
    let cwd = std::env::var("T3_LIVE_CWD").unwrap();
    let prompt = std::env::var("T3_LIVE_PROMPT").unwrap();
    let resume = std::env::var("T3_LIVE_RESUME").ok();
    let spec = TurnSpec {
        prompt,
        cwd,
        provider: Some(ProviderTurn {
            driver,
            binary_path: std::env::var("T3_LIVE_BINARY").unwrap_or_default(),
            resume,
            ..ProviderTurn::default()
        }),
        ..TurnSpec::default()
    };
    let (cancel, cancelled) = oneshot::channel();
    let receiver = start(spec, cancelled, TEST_SERVERS.clone()).unwrap();
    if let Ok(seconds) = std::env::var("T3_LIVE_CANCEL_AFTER") {
        let seconds: u64 = seconds.parse().unwrap();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
            let _ = cancel.send(());
        });
    } else {
        std::mem::forget(cancel);
    }
    let (events, exit) = collect(receiver).await;
    for event in &events {
        println!("{}", serde_json::to_string(event).unwrap());
    }
    println!("{exit:?}");
}

#[tokio::test]
async fn an_instance_runs_its_turns_in_one_app_server_on_its_loaded_thread() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("provider.log");
    let mut spec = fake_spec("codex", "codex_two_turns.json", &log, None);
    spec.provider.as_mut().unwrap().instance_id = format!("codex-{}", uuid::Uuid::new_v4());
    let (first, exit) = run(spec.clone()).await;
    assert!(exit.success, "{first:#?}");
    let native = first
        .iter()
        .find_map(|event| match event {
            ProviderEvent::ProviderThread {
                native_thread_id, ..
            } => Some(native_thread_id.clone()),
            _ => None,
        })
        .unwrap();
    // The second turn resumes the thread the shared app-server still has
    // loaded, with the same model and runtime policy: no `thread/resume`.
    spec.provider.as_mut().unwrap().resume = Some(native);
    let (second, exit) = run(spec).await;
    assert!(exit.success, "{second:#?}");
    let launches = std::fs::read_to_string(format!("{}.launch", log.display())).unwrap();
    assert_eq!(launches.lines().count(), 1, "one app-server for both turns");
    let methods: Vec<String> = received(&log)
        .iter()
        .filter_map(|message| message["method"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(methods.iter().filter(|m| *m == "initialize").count(), 1);
    assert_eq!(methods.iter().filter(|m| *m == "turn/start").count(), 2);
    assert!(!methods.iter().any(|m| m == "thread/resume"), "{methods:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn claude_turn_finds_the_vendor_install_dir_without_a_shell_restart() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("home");
    let user_bin = dir.path().join("user-bin");
    std::fs::create_dir_all(&user_bin).unwrap();
    let vendor = root.join(".local/bin");
    // Installed after the server's environment was captured, off PATH.
    install_fake_claude(&vendor.join("claude"));
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CLAUDE_AGENT, "claude_turn.json", &log, None);
    spec.env.extend([
        ("HOME".into(), root.display().to_string()),
        ("PATH".into(), user_bin.display().to_string()),
        ("FAKE_PROVIDER_LAUNCH_PATH".into(), "1".into()),
    ]);
    spec.provider.as_mut().unwrap().binary_path = "claude".into();

    let (events, exit) = run(spec).await;

    assert!(exit.success, "{events:#?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    assert_eq!(
        turn_launch_path(&log),
        format!("{}:{}", user_bin.display(), vendor.display())
    );
}

#[cfg(unix)]
#[tokio::test]
async fn claude_turn_keeps_user_path_entries_before_the_vendor_install_dir() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("home");
    let user_bin = dir.path().join("user-bin");
    install_fake_claude(&user_bin.join("claude"));
    let vendor = root.join(".local/bin");
    std::fs::create_dir_all(&vendor).unwrap();
    let broken = vendor.join("claude");
    std::fs::write(&broken, "#!/bin/sh\nexit 1\n").unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&broken, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CLAUDE_AGENT, "claude_turn.json", &log, None);
    spec.env.extend([
        ("HOME".into(), root.display().to_string()),
        ("PATH".into(), user_bin.display().to_string()),
        ("FAKE_PROVIDER_LAUNCH_PATH".into(), "1".into()),
    ]);
    spec.provider.as_mut().unwrap().binary_path = "claude".into();

    let (events, exit) = run(spec).await;

    assert!(exit.success, "{events:#?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    assert_eq!(
        turn_launch_path(&log),
        format!("{}:{}", user_bin.display(), vendor.display())
    );
}

#[cfg(unix)]
#[tokio::test]
async fn claude_turn_keeps_a_custom_binary_path_over_the_vendor_install_dir() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("home");
    let user_bin = dir.path().join("user-bin");
    std::fs::create_dir_all(&user_bin).unwrap();
    let vendor = root.join(".local/bin");
    std::fs::create_dir_all(&vendor).unwrap();
    let broken = vendor.join("claude");
    std::fs::write(&broken, "#!/bin/sh\nexit 1\n").unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&broken, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let custom = dir.path().join("tools/claude-custom");
    install_fake_claude(&custom);
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CLAUDE_AGENT, "claude_turn.json", &log, None);
    spec.env.extend([
        ("HOME".into(), root.display().to_string()),
        ("PATH".into(), user_bin.display().to_string()),
        ("FAKE_PROVIDER_LAUNCH_PATH".into(), "1".into()),
    ]);
    spec.provider.as_mut().unwrap().binary_path = custom.display().to_string();

    let (events, exit) = run(spec).await;

    assert!(exit.success, "{events:#?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    assert_eq!(
        turn_launch_path(&log),
        format!("{}:{}", user_bin.display(), vendor.display())
    );
}

#[tokio::test]
async fn a_claude_thread_sends_its_next_turn_to_its_running_cli() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("provider.log");
    let mut spec = fake_spec(CLAUDE_AGENT, "claude_two_turns.json", &log, None);
    let (first, exit) = run(spec.clone()).await;
    assert!(exit.success, "{first:#?}");
    let session = first
        .iter()
        .rev()
        .find_map(|event| match event {
            ProviderEvent::ProviderThread {
                native_thread_id, ..
            } => Some(native_thread_id.clone()),
            _ => None,
        })
        .unwrap();
    // The next turn resumes the session the thread's CLI still runs: it is
    // written to that CLI, not to a new one.
    spec.provider.as_mut().unwrap().resume = Some(session);
    let (second, exit) = run(spec).await;
    assert!(exit.success, "{second:#?}");
    let launches = std::fs::read_to_string(format!("{}.launch", log.display())).unwrap();
    assert_eq!(launches.lines().count(), 1, "one CLI for both turns");
    let prompts = received(&log)
        .iter()
        .filter(|message| message["type"] == "user")
        .count();
    assert_eq!(prompts, 2);
}

/// A steer the turn completes without taking was still delivered, as the
/// reference counts an offered steer: Claude answers it next on its own,
/// which the kept session reports as a wake, and the continuation turn shows
/// that answer without writing the steer again.
#[tokio::test]
async fn a_steer_claude_answers_after_its_turn_is_a_wake() {
    let processes = std::sync::Arc::new(ProviderProcesses::default());
    let mut wakes = processes.take_wakes().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CLAUDE_AGENT, "claude_steer_untaken.json", &log, None);
    spec.turn_id = format!("untaken-{}", uuid::Uuid::new_v4());
    spec.provider.as_mut().unwrap().app_thread_id = "thread:steer".into();
    let turn_id = spec.turn_id.clone();
    let (_cancel, cancelled) = oneshot::channel();
    let mut events = start(spec.clone(), cancelled, processes.clone()).unwrap();
    let mut first = Vec::new();
    loop {
        match events.recv().await.expect("the turn runs") {
            TurnEvent::Provider(event) => {
                let running = matches!(&event, ProviderEvent::TurnItem { item }
                    if item.kind == "command_execution" && item.status == "running");
                first.push(event);
                if running {
                    break;
                }
            }
            TurnEvent::Exited(exit) => panic!("the turn ended first: {exit:?}"),
            _ => {}
        }
    }
    let steer = "Delegated task t1 finished.";
    assert!(respond(
        &turn_id,
        crate::workspace::provider::RuntimeResponse {
            id: "message:delivery".into(),
            steer: Some(steer.into()),
            ..Default::default()
        }
    ));
    let (rest, exit) = collect(events).await;
    assert!(exit.success, "{rest:#?}");
    first.extend(rest);
    let settled: Vec<(&str, bool)> = first
        .iter()
        .filter_map(|event| match event {
            ProviderEvent::SteerUpdated {
                message_id,
                status,
                untaken,
                ..
            } if message_id == "message:delivery" => Some((status.as_str(), *untaken)),
            _ => None,
        })
        .collect();
    assert_eq!(settled, [("pending", false), ("completed", false)]);
    let session = first
        .iter()
        .rev()
        .find_map(|event| match event {
            ProviderEvent::ProviderThread {
                native_thread_id, ..
            } => Some(native_thread_id.clone()),
            _ => None,
        })
        .unwrap();
    let wake = tokio::time::timeout(std::time::Duration::from_secs(30), wakes.recv())
        .await
        .expect("Claude's answer to the steer is a wake")
        .unwrap();
    assert_eq!(wake.native_thread_id, session);
    // The continuation, on the same CLI.
    spec.turn_id = format!("continuation-{}", uuid::Uuid::new_v4());
    spec.prompt = crate::provider_continuation::CONTINUATION_MESSAGE_TEXT.into();
    let provider = spec.provider.as_mut().unwrap();
    provider.resume = Some(session);
    provider.continuation = true;
    let (_cancel, cancelled) = oneshot::channel();
    let (second, exit) = collect(start(spec, cancelled, processes.clone()).unwrap()).await;
    assert!(exit.success, "{second:#?}");
    let written = received(&log)
        .iter()
        .filter(|message| message["type"] == "user")
        .count();
    assert_eq!(written, 2, "the first prompt and the steer, nothing again");
    assert!(!second
        .iter()
        .any(|event| matches!(event, ProviderEvent::PromptDelivered { .. })));
    assert!(second
        .iter()
        .any(|event| matches!(event, ProviderEvent::TurnItem { item } if item.kind == "assistant_message")));
    processes.shutdown(std::time::Duration::from_secs(1)).await;
}

#[tokio::test]
async fn grok_turn_streams_reasoning_a_command_and_the_reply() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(GROK, "grok_turn.json", &log, None)).await;
    assert!(exit.success && !exit.cancelled, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    assert_eq!(native_thread(&events), ("grok-session-1".into(), false));
    assert!(events.iter().any(|e| matches!(
        e,
        ProviderEvent::ProviderTurn { native_turn_id: Some(id), .. }
            if id == "provider-instance:grok:grok-session-1:turn:1"
    )));
    let reasoning = items(&events, "reasoning");
    assert_eq!(
        reasoning
            .last()
            .map(|item| (item.status.as_str(), &item.fields["text"])),
        Some(("completed", &json!("I'll run the command.")))
    );
    let command = items(&events, "command_execution");
    let done = command.last().expect("the command");
    assert_eq!(
        (
            done.status.as_str(),
            &done.fields["input"],
            &done.fields["exitCode"]
        ),
        ("completed", &json!("echo hi"), &json!(0))
    );
    assert_eq!(done.fields["nativeItemRef"]["nativeId"], "call-1");
    assert_eq!(final_text(&events), "Ran echo hi; it printed hi.");
    // The turn's usage is unavailable, and goes with its end.
    let ProviderEvent::TurnTerminal { closing, .. } = events.last().unwrap() else {
        unreachable!()
    };
    assert!(closing.iter().any(|e| matches!(
        e,
        ProviderEvent::TurnUsage { usage } if usage["usageStatus"] == "unavailable"
    )));
    let sent = received(&log);
    let methods: Vec<&str> = sent.iter().filter_map(|m| m["method"].as_str()).collect();
    assert_eq!(methods, ["initialize", "session/new", "session/prompt"]);
    assert_eq!(
        sent[0]["params"]["_meta"],
        json!({"clientType": "extension"})
    );
    let prompt = &sent[2]["params"];
    assert_eq!(
        prompt["_meta"],
        json!({"promptId": "t3-xai-prompt-1", "requestId": "t3-xai-prompt-1"})
    );
    let text = prompt["prompt"][0]["text"].as_str().unwrap();
    assert!(text.starts_with("<t3_code_instructions>\n## T3 Code interaction mode: Default"));
    assert!(text.ends_with("<user_request>\nSay hello\n</user_request>"));
    assert!(prompt["prompt"][1]["text"]
        .as_str()
        .unwrap()
        .contains("through the Grok harness, as grok-build."));
}

#[tokio::test]
async fn grok_turn_waits_for_the_users_approval() {
    let (request, log, exit) = answered_turn(
        GROK,
        "grok_approval.json",
        "turn-grok-approval",
        "approval-required",
        |request| crate::workspace::provider::RuntimeResponse {
            id: request.id.clone(),
            decision: Some("accept".into()),
            ..Default::default()
        },
    )
    .await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(
        (request.kind.as_str(), request.native_request_id.as_str()),
        ("command", "call-1")
    );
    assert_eq!(request.fields["prompt"], "echo hi");
    // Bash's "always allow" is not offered; Grok's own options map to T3's.
    assert_eq!(
        request.fields["options"],
        json!([{"decision": "cancel", "label": "Cancel"},
            {"decision": "decline", "label": "Decline"},
            {"decision": "accept", "label": "Approve"}])
    );
    let answer = log
        .iter()
        .find(|m| m["id"] == "perm-1" && m.get("result").is_some())
        .expect("the approval was answered");
    assert_eq!(
        answer["result"],
        json!({"outcome": {"outcome": "selected", "optionId": "allow-once"}})
    );
}

#[tokio::test]
async fn grok_turn_fails_with_groks_own_message() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(GROK, "grok_failed.json", &log, None)).await;
    assert!(!exit.success);
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    let failure = failure.unwrap();
    assert_eq!(
        (
            failure.class.as_str(),
            failure.message.as_str(),
            failure.code.as_deref()
        ),
        (
            "provider_error",
            "API error (status 400 Bad Request): invalid_request_error: grok prompt error fixture",
            Some("-32603")
        )
    );
}

#[tokio::test]
async fn grok_stop_ends_the_turn_without_a_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (cancel, cancelled) = oneshot::channel();
    let mut events = start(
        fake_spec(GROK, "grok_interrupt.json", &log, None),
        cancelled,
        TEST_SERVERS.clone(),
    )
    .unwrap();
    // Stop once the command runs.
    while let Some(event) = events.recv().await {
        if matches!(&event, TurnEvent::Provider(ProviderEvent::TurnItem { item })
            if item.kind == "command_execution" && item.status == "running")
        {
            break;
        }
    }
    cancel.send(()).unwrap();
    let (rest, exit) = collect(events).await;
    assert!(exit.cancelled && !exit.success, "{exit:?}");
    assert_eq!(terminal(&rest), (TurnStatus::Interrupted, None));
    assert!(items(&rest, "command_execution")
        .iter()
        .any(|item| item.status == "interrupted"));
    // Grok's Stop kills its process rather than cancelling the prompt.
    assert!(!received(&log)
        .iter()
        .any(|m| m["method"] == "session/cancel"));
}

#[tokio::test]
async fn missing_grok_fails_to_start_its_session() {
    let spec = TurnSpec {
        prompt: "hi".into(),
        cwd: "/".into(),
        provider: Some(ProviderTurn {
            driver: GROK.into(),
            binary_path: "/nonexistent/grok".into(),
            ..ProviderTurn::default()
        }),
        ..TurnSpec::default()
    };
    let (events, exit) = run(spec).await;
    assert!(!exit.success);
    assert_eq!(terminal(&events).0, TurnStatus::Failed);
    assert!(!events
        .iter()
        .any(|e| matches!(e, ProviderEvent::ProviderTurn { .. })));
}

/// What a Stop leaves is only for a turn that resumes the stopped session:
/// a later turn on the thread that resumes nothing starts a session of its own.
#[tokio::test]
async fn grok_turn_after_a_stop_loads_only_the_session_it_resumes() {
    let dir = tempfile::tempdir().unwrap();
    let stopped_log = dir.path().join("stopped.jsonl");
    let mut spec = fake_spec(GROK, "grok_interrupt.json", &stopped_log, None);
    spec.provider.as_mut().unwrap().app_thread_id = "thread:stop-then-new".into();
    let (cancel, cancelled) = oneshot::channel();
    let mut events = start(spec, cancelled, TEST_SERVERS.clone()).unwrap();
    while let Some(event) = events.recv().await {
        if matches!(&event, TurnEvent::Provider(ProviderEvent::TurnItem { item })
            if item.kind == "command_execution" && item.status == "running")
        {
            break;
        }
    }
    cancel.send(()).unwrap();
    let (_, exit) = collect(events).await;
    assert!(exit.cancelled, "{exit:?}");
    let log = dir.path().join("next.jsonl");
    let mut spec = fake_spec(GROK, "grok_turn.json", &log, None);
    spec.provider.as_mut().unwrap().app_thread_id = "thread:stop-then-new".into();
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let methods: Vec<String> = received(&log)
        .iter()
        .filter_map(|m| m["method"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(methods, ["initialize", "session/new", "session/prompt"]);
}

#[tokio::test]
async fn acp_registry_turn_runs_in_the_generic_flavor() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(ACP_REGISTRY, "acp_turn.json", &log, None)).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    assert_eq!(native_thread(&events), ("acp-session-1".into(), false));
    assert_eq!(final_text(&events), "Ran echo hi; it printed hi.");
    let sent = received(&log);
    let methods: Vec<&str> = sent.iter().filter_map(|m| m["method"].as_str()).collect();
    assert_eq!(methods, ["initialize", "session/new", "session/prompt"]);
    // No Grok `_meta`: neither the client type nor prompt ids.
    assert!(sent[0]["params"].get("_meta").is_none());
    assert_eq!(
        sent[0]["params"]["capabilities"]["elicitation"],
        json!({"form": {}, "url": {}})
    );
    assert!(sent[2]["params"].get("_meta").is_none());
    assert!(sent[2]["params"]["prompt"][1]["text"]
        .as_str()
        .unwrap()
        .contains("through the acpRegistry harness."));
}

#[tokio::test]
async fn acp_registry_stop_cancels_the_prompt_and_keeps_the_agent() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (cancel, cancelled) = oneshot::channel();
    let mut events = start(
        fake_spec(ACP_REGISTRY, "acp_interrupt.json", &log, None),
        cancelled,
        TEST_SERVERS.clone(),
    )
    .unwrap();
    while let Some(event) = events.recv().await {
        if matches!(&event, TurnEvent::Provider(ProviderEvent::TurnItem { item })
            if item.kind == "command_execution" && item.status == "running")
        {
            break;
        }
    }
    cancel.send(()).unwrap();
    let (rest, exit) = collect(events).await;
    assert!(exit.cancelled && !exit.success, "{exit:?}");
    assert_eq!(terminal(&rest), (TurnStatus::Interrupted, None));
    // The agent reported the call cancelled; T3 interrupted it.
    assert!(items(&rest, "command_execution")
        .iter()
        .any(|item| item.status == "interrupted"));
    let cancels: Vec<Value> = received(&log)
        .into_iter()
        .filter(|m| m["method"] == "session/cancel")
        .collect();
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0]["params"], json!({"sessionId": "acp-session-1"}));
}

#[tokio::test]
async fn acp_registry_auto_mode_answers_requests_itself() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(ACP_REGISTRY, "acp_approval.json", &log, None);
    spec.provider.as_mut().unwrap().runtime_mode = "auto".into();
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert!(!events
        .iter()
        .any(|e| matches!(e, ProviderEvent::RuntimeRequestOpened { .. })));
    let answer = received(&log)
        .into_iter()
        .find(|m| m["id"] == "perm-1")
        .expect("the request was answered");
    assert_eq!(
        answer["result"],
        json!({"outcome": {"outcome": "selected", "optionId": "allow"}})
    );
}

#[tokio::test]
async fn pi_turn_streams_thinking_a_command_and_the_reply() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(PI, "pi_turn.json", &log, None)).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    assert_eq!(
        native_thread(&events),
        ("/pi-sessions/session-1.jsonl".into(), false)
    );
    assert_eq!(
        items(&events, "reasoning")
            .last()
            .map(|item| &item.fields["text"]),
        Some(&json!("I'll run the command."))
    );
    let command = items(&events, "command_execution");
    let done = command.last().expect("the command");
    assert_eq!(
        (
            done.status.as_str(),
            &done.fields["input"],
            &done.fields["exitCode"]
        ),
        ("completed", &json!("echo hi"), &json!(0))
    );
    assert!(events.iter().any(|e| matches!(
        e,
        ProviderEvent::CommandOutputDelta { chunk, .. } if chunk == "hi\n"
    )));
    assert_eq!(final_text(&events), "Ran echo hi; it printed hi.");
    // The session's statistics give the turn's usage.
    assert!(events.iter().any(|e| matches!(
        e,
        ProviderEvent::Usage { usage } if usage.used_tokens == 1814 && usage.max_tokens == Some(400_000)
    )));
    let sent: Vec<String> = received(&log)
        .iter()
        .filter_map(|m| m["type"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(
        sent,
        [
            "get_state",
            "get_available_models",
            "get_entries",
            "prompt",
            "get_state",
            "get_entries",
            "get_session_stats"
        ]
    );
    let prompt = received(&log)
        .into_iter()
        .find(|m| m["type"] == "prompt")
        .unwrap();
    assert_eq!(
        (
            &prompt["message"],
            &prompt["streamingBehavior"],
            &prompt["id"]
        ),
        (&json!("Say hello"), &json!("steer"), &json!("t3-prompt-0"))
    );
}

#[tokio::test]
async fn pi_turn_fails_with_the_models_error() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(PI, "pi_failed.json", &log, None)).await;
    assert!(!exit.success);
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    assert_eq!(
        failure.unwrap().message,
        "429 Too Many Requests: rate limited by the fixture"
    );
}

#[tokio::test]
async fn pi_stop_aborts_and_stops_the_process() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (cancel, cancelled) = oneshot::channel();
    let mut events = start(
        fake_spec(PI, "pi_interrupt.json", &log, None),
        cancelled,
        TEST_SERVERS.clone(),
    )
    .unwrap();
    while let Some(event) = events.recv().await {
        if matches!(&event, TurnEvent::Provider(ProviderEvent::TurnItem { item })
            if item.kind == "command_execution" && item.status == "running")
        {
            break;
        }
    }
    cancel.send(()).unwrap();
    let (rest, exit) = collect(events).await;
    assert!(exit.cancelled && !exit.success, "{exit:?}");
    assert_eq!(terminal(&rest), (TurnStatus::Interrupted, None));
    let sent: Vec<String> = received(&log)
        .iter()
        .filter_map(|m| m["type"].as_str().map(str::to_owned))
        .collect();
    let at = sent
        .iter()
        .position(|kind| kind == "clear_queue")
        .expect("the queue was cleared");
    assert_eq!(
        &sent[at..at + 4],
        ["clear_queue", "abort", "get_state", "get_entries"]
    );
    assert!(!sent.contains(&"get_session_stats".to_owned()));
}

#[tokio::test]
async fn pi_turn_asks_the_user_before_a_command() {
    let (request, log, exit) = answered_turn(
        PI,
        "pi_approval.json",
        "turn-pi-approval",
        "approval-required",
        |request| crate::workspace::provider::RuntimeResponse {
            id: request.id.clone(),
            decision: Some("decline".into()),
            ..Default::default()
        },
    )
    .await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(
        (request.kind.as_str(), request.native_request_id.as_str()),
        ("command", "ui-1")
    );
    assert_eq!(request.fields["title"], "Allow bash?");
    let answer = log
        .iter()
        .find(|m| m["type"] == "extension_ui_response")
        .expect("the dialog was answered");
    assert_eq!(
        answer,
        &json!({"type": "extension_ui_response", "id": "ui-1", "confirmed": false})
    );
}

/// An OpenCode turn on the fake `opencode serve` playing `scenario`; its
/// requests are logged to `<log>.http`.
fn opencode_spec(dir: &Path, scenario: &str, log: &Path) -> TurnSpec {
    let shim = dir.join("opencode");
    // Quote both paths: a checkout can live under a directory with spaces.
    let quote = |path: PathBuf| format!("'{}'", path.display().to_string().replace('\'', "'\\''"));
    std::fs::write(
        &shim,
        format!(
            "#!/bin/sh\nexec python3 {} {} \"$@\"\n",
            quote(fixtures().join("fake_opencode.py")),
            quote(fixtures().join(scenario)),
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let mut spec = fake_spec(OPENCODE, scenario, log, None);
    if let Some(provider) = spec.provider.as_mut() {
        provider.binary_path = shim.display().to_string();
        provider.model = "anthropic/claude-opus-5-5".into();
        provider.native_turn = "attempt:attempt-1".into();
    }
    spec
}

/// Run an OpenCode turn on provider processes of its own, which are shut
/// down afterwards, so no `opencode serve` outlives the test.
async fn run_opencode(spec: TurnSpec) -> (Vec<ProviderEvent>, TurnExit) {
    let processes = std::sync::Arc::new(ProviderProcesses::default());
    let (_cancel, cancelled) = oneshot::channel();
    let ran = collect(start(spec, cancelled, processes.clone()).unwrap()).await;
    processes.opencode.shutdown().await;
    ran
}

fn opencode_requests(log: &Path) -> Vec<Value> {
    std::fs::read_to_string(format!("{}.http", log.display()))
        .unwrap_or_default()
        .lines()
        .filter(|line| line.starts_with('{'))
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

fn assert_opencode_final_usage(events: &[ProviderEvent]) {
    let Some(ProviderEvent::TurnTerminal { closing, .. }) = events.last() else {
        panic!("missing turn end");
    };
    assert!(closing
        .iter()
        .any(|e| matches!(e, ProviderEvent::Usage { usage }
        if usage.used_tokens == 4380 && usage.max_tokens == Some(180_000))));
    assert!(closing
        .iter()
        .any(|e| matches!(e, ProviderEvent::TurnUsage { usage }
        if usage["usageStatus"] == "complete")));
    assert!(!events.iter().any(|e| matches!(
        e,
        ProviderEvent::Usage { .. } | ProviderEvent::TurnUsage { .. }
    )));
}

#[tokio::test]
async fn opencode_turn_streams_reasoning_tools_and_the_reply() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("oc.log");
    let (events, exit) = run_opencode(opencode_spec(dir.path(), "opencode_turn.json", &log)).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    assert_eq!(native_thread(&events), ("ses_1".into(), false));
    let command = items(&events, "command_execution");
    let done = command.last().expect("the command");
    assert_eq!(
        (
            done.status.as_str(),
            &done.fields["input"],
            &done.fields["exitCode"]
        ),
        ("completed", &json!("echo hi"), &json!(0))
    );
    let edit = items(&events, "file_change");
    assert_eq!(edit.last().unwrap().fields["fileName"], "/w/notes.txt");
    assert_eq!(final_text(&events), "Ran echo hi and wrote notes.txt.");
    let parts = items(&events, "assistant_message");
    let completed: Vec<_> = parts
        .iter()
        .filter(|item| item.id == "prt_t1" && item.status == "completed")
        .collect();
    // The part, assistant message and turn each reported completion.
    assert_eq!(completed.len(), 3);
    for part in completed {
        assert_eq!(part.fields["startedAt"], "2026-01-01T00:00:00.007Z");
        assert_eq!(part.fields["completedAt"], "2026-01-01T00:00:00.008Z");
    }
    // The last step's tokens, with the catalog's input limit as the window.
    assert_opencode_final_usage(&events);
    // The turn is named by its session and attempt, then by its user message.
    assert!(events.iter().any(|e| matches!(
        e,
        ProviderEvent::ProviderTurn { native_turn_id: Some(id), .. } if id == "ses_1:attempt:attempt-1"
    )));
    let requests = opencode_requests(&log);
    let session = requests
        .iter()
        .find(|r| r["method"] == "POST" && r["path"] == "/session")
        .expect("a session was created");
    assert_eq!(session["body"]["permission"][0]["action"], "allow");
    let prompt = requests
        .iter()
        .find(|r| r["path"] == "/session/ses_1/prompt_async")
        .expect("the prompt");
    assert!(prompt["body"]["messageID"]
        .as_str()
        .is_some_and(|id| id.starts_with("msg_") && id.len() == 44));
    assert_eq!(
        prompt["body"]["model"],
        json!({"providerID": "anthropic", "modelID": "claude-opus-5-5"})
    );
    assert_eq!(
        prompt["body"]["parts"],
        json!([{"type": "text", "text": "Say hello"}])
    );
    assert!(prompt["body"]["system"]
        .as_str()
        .is_some_and(|s| s.contains("through the OpenCode harness, as anthropic/claude-opus-5-5")));
}

#[tokio::test]
async fn opencode_turn_fails_with_the_providers_error() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("oc.log");
    let (events, exit) =
        run_opencode(opencode_spec(dir.path(), "opencode_failed.json", &log)).await;
    assert!(!exit.success);
    let (status, failure) = terminal(&events);
    let failure = failure.expect("a failure");
    assert_eq!(status, TurnStatus::Failed);
    assert_eq!(
        (failure.class.as_str(), failure.message.as_str()),
        ("usage_limit", "Rate limit reached for this model.")
    );
}

#[tokio::test]
async fn opencode_stop_aborts_the_session_and_waits_for_idle() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("oc.log");
    let (cancel, cancelled) = oneshot::channel();
    let processes = std::sync::Arc::new(ProviderProcesses::default());
    let mut events = start(
        opencode_spec(dir.path(), "opencode_interrupt.json", &log),
        cancelled,
        processes.clone(),
    )
    .unwrap();
    while let Some(event) = events.recv().await {
        if matches!(&event, TurnEvent::Provider(ProviderEvent::TurnItem { item })
            if item.kind == "command_execution" && item.status == "running")
        {
            break;
        }
    }
    cancel.send(()).unwrap();
    let (rest, exit) = collect(events).await;
    processes.opencode.shutdown().await;
    assert!(exit.cancelled && !exit.success, "{exit:?}");
    assert_eq!(terminal(&rest), (TurnStatus::Interrupted, None));
    // The aborted tool ends interrupted, as OpenCode reports it.
    assert_eq!(
        items(&rest, "command_execution")
            .last()
            .map(|i| i.status.as_str()),
        Some("interrupted")
    );
    assert!(opencode_requests(&log)
        .iter()
        .any(|r| r["method"] == "POST" && r["path"] == "/session/ses_1/abort"));
}

#[tokio::test]
async fn antigravity_turn_signs_in_eagerly_and_reads_agys_command_shapes() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(ANTIGRAVITY, "agy_turn.json", &log, None);
    if let Some(provider) = spec.provider.as_mut() {
        provider.launch_args = vec!["acp".into()];
        provider.antigravity = Some(crate::workspace::provider::AntigravityLaunch {
            version: "1.6.2".into(),
            run_temp_parent: dir.path().join("tmp").display().to_string(),
            launch_error: String::new(),
        });
    }
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let sent: Vec<Value> = received(&log);
    let methods: Vec<&str> = sent.iter().filter_map(|m| m["method"].as_str()).collect();
    // Signed in right after initialize, before any session request.
    assert_eq!(&methods[..3], ["initialize", "authenticate", "session/new"]);
    let initialize = &sent[0]["params"];
    assert_eq!(initialize["clientCapabilities"]["fs"]["readTextFile"], true);
    assert_eq!(initialize["clientInfo"]["name"], "t3-code");
    // agy's command line and combined output.
    let command = items(&events, "command_execution");
    let done = command.last().expect("the command");
    assert_eq!(
        (
            done.status.as_str(),
            &done.fields["input"],
            &done.fields["output"]
        ),
        ("completed", &json!("echo hi"), &json!("hi\n"))
    );
}

#[tokio::test]
async fn antigravity_launch_error_fails_the_session_open() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(ANTIGRAVITY, "agy_turn.json", &log, None);
    if let Some(provider) = spec.provider.as_mut() {
        provider.antigravity = Some(crate::workspace::provider::AntigravityLaunch {
            launch_error: "Antigravity ACP runtime is not installed.".into(),
            ..Default::default()
        });
    }
    let (events, exit) = run(spec).await;
    assert!(!exit.success);
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    assert_eq!(
        failure.map(|f| f.message),
        Some("Antigravity ACP runtime is not installed.".into())
    );
    assert!(received(&log).is_empty(), "nothing was launched");
}

/// With no turn running, the thread's Claude CLI wakes on its own: the
/// session reports the wake once, and a continuation turn shows what the CLI
/// wrote without sending it anything (the reference drains its wake buffer).
#[tokio::test]
async fn an_idle_claude_wake_is_reported_and_its_continuation_shows_it() {
    let processes = std::sync::Arc::new(ProviderProcesses::default());
    let mut wakes = processes.take_wakes().expect("the wakes are taken once");
    assert!(processes.take_wakes().is_none());
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CLAUDE_AGENT, "claude_wake.json", &log, None);
    spec.turn_id = format!("wake-{}", uuid::Uuid::new_v4());
    spec.provider.as_mut().unwrap().app_thread_id = "thread:wake".into();
    let (_cancel, cancelled) = oneshot::channel();
    let (first, exit) = collect(start(spec.clone(), cancelled, processes.clone()).unwrap()).await;
    assert!(exit.success, "{first:#?}");
    let wake = tokio::time::timeout(std::time::Duration::from_secs(30), wakes.recv())
        .await
        .expect("the idle CLI reports its wake")
        .unwrap();
    assert_eq!(wake.driver, CLAUDE_AGENT);
    assert_eq!(wake.app_thread_id, "thread:wake");
    let session = first
        .iter()
        .rev()
        .find_map(|event| match event {
            ProviderEvent::ProviderThread {
                native_thread_id, ..
            } => Some(native_thread_id.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(wake.native_thread_id, session);
    // Its continuation, on the same CLI.
    spec.turn_id = format!("continuation-{}", uuid::Uuid::new_v4());
    spec.prompt = crate::provider_continuation::CONTINUATION_MESSAGE_TEXT.into();
    let provider = spec.provider.as_mut().unwrap();
    provider.resume = Some(session);
    provider.continuation = true;
    let (_cancel, cancelled) = oneshot::channel();
    let (second, exit) = collect(start(spec, cancelled, processes.clone()).unwrap()).await;
    assert!(exit.success, "{second:#?}");
    assert!(second
        .iter()
        .any(|event| matches!(event, ProviderEvent::TurnItem { item }
        if item.kind == "assistant_message"
            && item.fields["text"] == "The build I left running finished; it passed.")));
    assert!(!second
        .iter()
        .any(|event| matches!(event, ProviderEvent::PromptDelivered { .. })));
    let prompts = received(&log)
        .iter()
        .filter(|message| message["type"] == "user")
        .count();
    assert_eq!(prompts, 1, "only the first turn's prompt reached the CLI");
    processes.shutdown(std::time::Duration::from_secs(1)).await;
}

#[tokio::test]
async fn claude_fork_continues_its_source_session_under_a_new_id() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("claude-home");
    let project = home.join("projects").join("-workspace");
    std::fs::create_dir_all(&project).unwrap();
    let source = format!("sess-source-{}", uuid::Uuid::new_v4());
    std::fs::write(
        project.join(format!("{source}.jsonl")),
        "{\"type\":\"user\",\"message\":{}}\n",
    )
    .unwrap();
    let fork = |name: &str, source: &str| {
        let log = dir.path().join(name);
        let mut spec = fake_spec(CLAUDE_AGENT, "claude_turn.json", &log, None);
        spec.env
            .push(("CLAUDE_CONFIG_DIR".into(), home.display().to_string()));
        let provider = spec.provider.as_mut().unwrap();
        provider.fork_session = Some(source.to_owned());
        provider.recovery_prompt = Some("History\n\nHello".into());
        (spec, log)
    };
    // Its conversation is saved: the CLI forks it.
    let (spec, log) = fork("native.jsonl", &source);
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    let (session, resumed) = native_thread(&events);
    assert!(resumed && session != source);
    let args = std::fs::read_to_string(dir.path().join("native.jsonl.args")).unwrap();
    assert!(
        args.contains(&format!("--resume={source} --fork-session")),
        "{args}"
    );
    assert!(args.contains(&format!("--session-id={session}")), "{args}");
    assert_eq!(first_prompt(&log), json!("Say hello"));
    // None is saved: a fresh session takes the source's history.
    let (spec, log) = fork("portable.jsonl", "sess-unsaved");
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    let (_, resumed) = native_thread(&events);
    assert!(!resumed);
    let args = std::fs::read_to_string(dir.path().join("portable.jsonl.args")).unwrap();
    assert!(
        !args.contains("--resume") && !args.contains("--fork-session"),
        "{args}"
    );
    assert_eq!(first_prompt(&log), json!("History\n\nHello"));
}

/// An OpenCode 2 turn on the fake server playing `scenario`, on an instance
/// of its own (an instance shares one OpenCode 2 session).
fn opencode2_spec(dir: &Path, scenario: &str, log: &Path) -> TurnSpec {
    let mut spec = opencode_spec(dir, scenario, log);
    if let Some(provider) = spec.provider.as_mut() {
        provider.instance_id = format!("opencode2:{}", log.display());
        provider.thread_title = "Thread".into();
    }
    spec
}

/// Close a test's OpenCode 2 sessions and stop the servers they borrowed,
/// which would otherwise outlive the test process.
async fn stop_opencode2(processes: &ProviderProcesses) {
    processes.opencode.shutdown().await;
    processes.opencode.owners().stop_all().await;
}

#[tokio::test]
async fn opencode2_turn_prompts_its_session_and_ends_with_the_execution() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("oc2.log");
    let processes = std::sync::Arc::new(ProviderProcesses::default());
    let (_cancel, cancelled) = oneshot::channel();
    let spec = opencode2_spec(dir.path(), "opencode2_turn.json", &log);
    let (events, exit) = collect(start(spec, cancelled, processes.clone()).unwrap()).await;
    stop_opencode2(&processes).await;
    assert!(exit.success, "{events:#?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    assert_eq!(native_thread(&events), ("ses_1".into(), false));
    // The thread reports the OpenCode 2 server it runs on.
    assert!(events.iter().any(|e| matches!(
        e,
        ProviderEvent::ProviderThread { opencode2: Some(server), .. } if server.version == "2.2.6"
    )));
    // The weak rewind reference must be exactly the timestamped id sent on the wire.
    let prompt_id = events
        .iter()
        .find_map(|e| match e {
            ProviderEvent::ProviderTurn {
                native_turn_ref: Some(reference),
                ..
            } if reference["strength"] == "weak" => reference["nativeId"].as_str(),
            _ => None,
        })
        .unwrap();
    assert!(prompt_id
        .strip_prefix("msg_t3_turn_ses_1:attempt-1:")
        .is_some_and(|stamp| stamp.parse::<u64>().is_ok()));
    let command = items(&events, "command_execution");
    let done = command.last().expect("the shell call");
    assert_eq!(
        (
            done.status.as_str(),
            &done.fields["input"],
            &done.fields["output"]
        ),
        ("completed", &json!("echo hi"), &json!("hi\n"))
    );
    assert_eq!(final_text(&events), "Ran echo hi.");
    assert_opencode_final_usage(&events);
    let requests = opencode_requests(&log);
    let paths: Vec<String> = requests
        .iter()
        .map(|r| {
            format!(
                "{} {}",
                r["method"].as_str().unwrap(),
                r["path"].as_str().unwrap()
            )
        })
        .collect();
    assert_eq!(
        paths,
        [
            "POST /api/session",
            "PUT /api/experimental/session/ses_1/instructions/entries/t3-code",
            "POST /api/session/ses_1/prompt",
        ]
    );
    assert_eq!(requests[0]["body"]["title"], Value::Null);
    assert_eq!(
        requests[2]["body"],
        json!({"id": prompt_id, "text": "Say hello", "delivery": null, "resume": null})
    );
}

#[tokio::test]
async fn opencode2_stop_interrupts_the_execution() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("oc2.log");
    let (cancel, cancelled) = oneshot::channel();
    let processes = std::sync::Arc::new(ProviderProcesses::default());
    let mut events = start(
        opencode2_spec(dir.path(), "opencode2_interrupt.json", &log),
        cancelled,
        processes.clone(),
    )
    .unwrap();
    while let Some(event) = events.recv().await {
        if matches!(&event, TurnEvent::Provider(ProviderEvent::TurnItem { item })
            if item.kind == "command_execution" && item.status == "running")
        {
            break;
        }
    }
    cancel.send(()).unwrap();
    let (rest, exit) = collect(events).await;
    stop_opencode2(&processes).await;
    assert!(exit.cancelled && !exit.success, "{exit:?}");
    assert_eq!(terminal(&rest), (TurnStatus::Interrupted, None));
    assert_eq!(
        items(&rest, "command_execution")
            .last()
            .map(|i| i.status.as_str()),
        Some("interrupted")
    );
    assert!(opencode_requests(&log)
        .iter()
        .any(|r| r["method"] == "POST" && r["path"] == "/api/session/ses_1/interrupt"));
}

#[tokio::test]
async fn kiro_turn_opts_into_hooks_and_reads_kiros_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(KIRO, "kiro_turn.json", &log, None)).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let sent: Vec<Value> = received(&log);
    let methods: Vec<&str> = sent.iter().filter_map(|m| m["method"].as_str()).collect();
    // Kiro's default model in Full access: nothing to set before the prompt.
    assert_eq!(
        &methods[..3],
        ["initialize", "session/new", "session/prompt"]
    );
    let initialize = &sent[0]["params"];
    assert_eq!(
        initialize["clientCapabilities"]["_meta"],
        json!({"kiro": {"hooks": {"enabled": true, "v2": true}}})
    );
    assert_eq!(
        initialize["clientCapabilities"]["elicitation"],
        json!({"form": {}})
    );
    assert!(sent[2]["params"].get("_meta").is_none());
    let args = std::fs::read_to_string(format!("{}.args", log.display())).unwrap();
    assert_eq!(args.trim(), "acp --agent-engine=v3 --auth-method=cli");
    // The command's output is Kiro's `message`; the read's too.
    let command = items(&events, "command_execution");
    let done = command.last().expect("the command");
    assert_eq!(
        (done.status.as_str(), &done.fields["output"]),
        ("completed", &json!("Output:\nhi\n\n\nExit Code: 0"))
    );
    let read = items(&events, "dynamic_tool");
    assert!(
        read.iter().all(|item| !item.id.contains("cloudconfig")),
        "Kiro's cloud-config call is not the turn's"
    );
    assert_eq!(
        read.last().map(|item| &item.fields["output"]),
        Some(&json!({"message": "Read the /workspace/notes.txt file: hello"}))
    );
    assert_eq!(final_text(&events), "Done: hi");
}

#[tokio::test]
async fn kiro_sets_its_model_then_the_effort_it_advertises() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(KIRO, "kiro_model.json", &log, None);
    if let Some(provider) = spec.provider.as_mut() {
        provider.model = "claude-opus-5.5".into();
        provider.reasoning_effort = Some("high".into());
    }
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let writes: Vec<Value> = received(&log)
        .into_iter()
        .filter(|m| m["method"] == "session/set_config_option")
        .map(|m| json!([m["params"]["configId"], m["params"]["value"]]))
        .collect();
    assert_eq!(
        writes,
        [
            json!(["model", "claude-opus-5.5"]),
            json!(["effortLevel", "high"])
        ]
    );
}

#[tokio::test]
async fn kiros_failed_prompt_says_kiros_error() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, _) = run(fake_spec(KIRO, "kiro_failed.json", &log, None)).await;
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    let failure = failure.expect("a failure");
    assert!(failure
        .message
        .starts_with("The model 'not-a-kiro-model' is not available."));
    assert_eq!(failure.code.as_deref(), Some("-32000"));
    assert_eq!(failure.class, "provider_error");
}

#[tokio::test]
async fn codex_turn_injects_the_handoff_history_before_its_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CODEX, "codex_inject.json", &log, None);
    spec.prompt = "History\n\nUser message:\nSay hello".into();
    let items = json!([{"type": "message", "role": "user",
        "content": [{"type": "input_text", "text": "History"}]}]);
    let provider = spec.provider.as_mut().unwrap();
    provider.inject_items = Some(items.clone());
    provider.injected_prompt = Some("Say hello".into());
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    let sent = received(&log);
    let methods: Vec<&str> = sent.iter().filter_map(|m| m["method"].as_str()).collect();
    let inject = methods
        .iter()
        .position(|m| *m == "thread/inject_items")
        .expect("injected");
    let turn = methods
        .iter()
        .position(|m| *m == "turn/start")
        .expect("a turn");
    assert!(inject < turn, "{methods:?}");
    let request = sent
        .iter()
        .find(|m| m["method"] == "thread/inject_items")
        .unwrap();
    assert_eq!(request["params"]["items"], items);
    let start = sent.iter().find(|m| m["method"] == "turn/start").unwrap();
    assert_eq!(start["params"]["input"][0]["text"], "Say hello");
    assert!(events.iter().any(|event| matches!(
        event,
        ProviderEvent::ProviderTurn {
            history_injected: true,
            ..
        }
    )));
}

/// The records of a thread's provider event log, by line.
fn event_log_records(dir: &Path, thread: &str) -> Vec<Value> {
    let segment = super::super::provider_event_log::resolve_thread_segment(Some(thread));
    let text = std::fs::read_to_string(dir.join(format!("events.{segment}.log")))
        .unwrap_or_else(|error| panic!("events.{segment}.log: {error}"));
    text.lines()
        .map(|line| {
            let (stamp, record) = line.split_once("] NTIVE: ").expect("a native line");
            assert!(stamp.starts_with('[') && stamp.ends_with('Z'), "{line}");
            serde_json::from_str(record).expect("a JSON record")
        })
        .collect()
}

#[tokio::test]
async fn provider_turns_write_their_frames_to_the_threads_event_log() {
    let logs = tempfile::tempdir().unwrap();
    let processes = std::sync::Arc::new(ProviderProcesses::with_event_log(
        super::super::provider_event_log::ProviderEventLog::open(logs.path()),
    ));
    let dir = tempfile::tempdir().unwrap();
    let mut threads = vec![];
    for (driver, scenario) in [
        (CODEX, "codex_turn.json"),
        (CLAUDE_AGENT, "claude_turn.json"),
        (GROK, "grok_turn.json"),
    ] {
        let log = dir.path().join(format!("{driver}.jsonl"));
        let mut spec = fake_spec(driver, scenario, &log, None);
        spec.turn_id = format!("run-{driver}");
        let thread = spec.provider.as_ref().unwrap().app_thread_id.clone();
        let (_cancel, cancelled) = oneshot::channel();
        let (events, exit) = collect(start(spec, cancelled, processes.clone()).unwrap()).await;
        assert!(exit.success, "{driver}: {exit:?}");
        assert_eq!(terminal(&events).0, TurnStatus::Completed);
        threads.push((driver, thread));
    }
    processes.shutdown(std::time::Duration::from_secs(1)).await;
    if let Ok(keep) = std::env::var("T3_KEEP_EVENT_LOGS") {
        for entry in std::fs::read_dir(logs.path()).unwrap().flatten() {
            std::fs::copy(entry.path(), Path::new(&keep).join(entry.file_name())).unwrap();
        }
    }

    // Codex: every decoded frame both ways, filed under the turn's thread,
    // with no token deltas.
    let codex = event_log_records(logs.path(), &threads[0].1);
    assert!(codex.iter().all(|r| r["provider"] == "codex"
        && r["protocol"] == "codex.app-server"
        && r["kind"] == "protocol"
        && r["providerSessionId"] == "provider-session:provider-instance::shared"
        && r["event"]["stage"] == "decoded"));
    let methods = |records: &[Value], direction: &str| -> Vec<String> {
        records
            .iter()
            .filter(|r| r["event"]["direction"] == direction)
            .filter_map(|r| r["event"]["payload"]["method"].as_str().map(str::to_owned))
            .collect()
    };
    let sent = methods(&codex, "outgoing");
    assert!(
        sent.contains(&"thread/start".into()) && sent.contains(&"turn/start".into()),
        "{sent:?}"
    );
    let heard = methods(&codex, "incoming");
    assert!(heard.contains(&"turn/completed".into()), "{heard:?}");
    assert!(
        !heard
            .iter()
            .any(|m| m.ends_with("/delta") || m.ends_with("TextDelta")),
        "{heard:?}"
    );
    // Replies come back to the thread that asked.
    assert!(codex.iter().any(|r| r["event"]["direction"] == "incoming"
        && r["event"]["payload"]["result"]["thread"]["id"].is_string()));
    // Frames tied to no thread go to the global log.
    assert!(!sent.contains(&"initialize".into()));
    let global = event_log_records(logs.path(), "");
    assert_eq!(
        methods(&global, "outgoing")[..2],
        ["initialize", "initialized"]
    );

    // Claude: the SDK's view, its prompt offered and its messages heard,
    // without partial-message deltas.
    let claude = event_log_records(logs.path(), &threads[1].1);
    assert!(claude.iter().all(|r| r["provider"] == "claudeAgent"
        && r["protocol"] == "claude-agent-sdk.query"
        && r["providerSessionId"]
            .as_str()
            .is_some_and(|s| s.ends_with(":run-claudeAgent"))));
    let types: Vec<(&str, &str)> = claude
        .iter()
        .map(|r| {
            (
                r["event"]["direction"].as_str().unwrap(),
                r["event"]["payload"]["type"].as_str().unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(types[0], ("outgoing", "query.open"));
    // The SDK's own handshake stays out; the shutdown closes the query.
    assert!(
        !types.iter().any(|t| t.1.starts_with("control_")),
        "{types:?}"
    );
    assert_eq!(types.last(), Some(&("outgoing", "query.close")));
    assert!(types.contains(&("outgoing", "prompt.offer")), "{types:?}");
    assert!(types.contains(&("incoming", "assistant")), "{types:?}");
    assert!(types.contains(&("incoming", "result")), "{types:?}");
    assert!(!claude
        .iter()
        .any(|r| r["event"]["payload"]["event"]["type"] == "content_block_delta"));

    // ACP: each request the client made, started and answered.
    let grok = event_log_records(logs.path(), &threads[2].1);
    let lifecycle: Vec<(&str, &str)> = grok
        .iter()
        .map(|r| {
            assert_eq!(r["event"]["kind"], "request");
            assert_eq!(r["event"]["provider"], GROK);
            assert_eq!(r["event"]["threadId"], threads[2].1.as_str());
            (
                r["event"]["payload"]["method"].as_str().unwrap(),
                r["event"]["payload"]["status"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        lifecycle,
        [
            ("initialize", "started"),
            ("initialize", "succeeded"),
            ("session/new", "started"),
            ("session/new", "succeeded"),
            ("session/prompt", "started"),
            ("session/prompt", "succeeded"),
            // The server's shutdown closes the thread's session.
            ("session/close", "started"),
            ("session/close", "succeeded"),
        ]
    );
}

#[tokio::test]
async fn pi_and_opencode_turns_write_their_event_logs() {
    let logs = tempfile::tempdir().unwrap();
    let processes = std::sync::Arc::new(ProviderProcesses::with_event_log(
        super::super::provider_event_log::ProviderEventLog::open(logs.path()),
    ));
    let dir = tempfile::tempdir().unwrap();
    // Each OpenCode its own folder: the spec writes the `opencode` shim there.
    let (oc, oc2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let specs = [
        fake_spec(PI, "pi_turn.json", &dir.path().join("pi.jsonl"), None),
        opencode_spec(oc.path(), "opencode_turn.json", &oc.path().join("oc.log")),
        opencode2_spec(
            oc2.path(),
            "opencode2_turn.json",
            &oc2.path().join("oc2.log"),
        ),
    ];
    let mut threads = vec![];
    for spec in specs {
        let thread = spec.provider.as_ref().unwrap().app_thread_id.clone();
        let (_cancel, cancelled) = oneshot::channel();
        let (events, exit) = collect(start(spec, cancelled, processes.clone()).unwrap()).await;
        assert!(exit.success, "{events:#?}");
        threads.push(thread);
    }
    processes.shutdown(std::time::Duration::from_secs(1)).await;
    processes.opencode.owners().stop_all().await;

    // Pi: its RPC frames both ways, without streamed tokens.
    let pi = event_log_records(logs.path(), &threads[0]);
    assert!(pi
        .iter()
        .all(|r| r["provider"] == "pi" && r["protocol"] == "pi.rpc"));
    for direction in ["incoming", "outgoing"] {
        assert!(
            pi.iter().any(|r| r["event"]["direction"] == direction),
            "{pi:#?}"
        );
    }
    assert!(!pi
        .iter()
        .any(|r| r["event"]["payload"]["assistantMessageEvent"]["type"]
            .as_str()
            .is_some_and(|kind| kind.ends_with("_delta"))));

    // OpenCode: each SDK call, its reply and each event, as shapes.
    for (thread, protocol) in [
        (&threads[1], "opencode-sdk.sse"),
        (&threads[2], "opencode2-sdk.sse"),
    ] {
        let records = event_log_records(logs.path(), thread);
        let calls: Vec<(&str, &str, &str)> = records
            .iter()
            .map(|r| {
                let event = &r["event"];
                assert_eq!(event["protocol"], protocol);
                assert_eq!(event["provider"], OPENCODE);
                assert_eq!(event["threadId"], thread.as_str());
                assert!(event["payload"]["payload"]["valueType"].is_string(), "{r}");
                (
                    event["payload"]["direction"].as_str().unwrap(),
                    event["payload"]["messageKind"].as_str().unwrap(),
                    event["payload"]["method"].as_str().unwrap(),
                )
            })
            .collect();
        assert!(
            calls.iter().any(|c| c.0 == "outgoing" && c.1 == "request"),
            "{calls:?}"
        );
        assert!(
            calls.iter().any(|c| c.0 == "incoming" && c.1 == "response"),
            "{calls:?}"
        );
        assert!(calls.iter().any(|c| c.1 == "notification"), "{calls:?}");
        assert!(!calls.iter().any(|c| c.2.ends_with(".delta")), "{calls:?}");
        if protocol == "opencode-sdk.sse" {
            assert!(
                calls.contains(&("outgoing", "request", "session.promptAsync")),
                "{calls:?}"
            );
        } else {
            assert!(
                calls.contains(&("outgoing", "request", "session.prompt")),
                "{calls:?}"
            );
        }
    }
}

/// The `session/set_config_option` writes a fake ACP agent received, as
/// `[configId, value]`.
fn config_writes(log: &Path) -> Vec<Value> {
    received(log)
        .into_iter()
        .filter(|m| m["method"] == "session/set_config_option")
        .map(|m| json!([m["params"]["configId"], m["params"]["value"]]))
        .collect()
}

#[tokio::test]
async fn fx_sets_its_backend_model_effort_and_mode() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(FX, "fx_model.json", &log, None);
    if let Some(provider) = spec.provider.as_mut() {
        provider.model = "codex:gpt-6-astra".into();
        provider.reasoning_effort = Some("high".into());
        provider.runtime_mode = "approval-required".into();
    }
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let sent = received(&log);
    let initialize = &sent[0]["params"];
    assert_eq!(
        initialize["clientCapabilities"]["elicitation"],
        json!({"form": {}})
    );
    assert!(initialize.get("_meta").is_none());
    assert!(initialize["clientCapabilities"].get("_meta").is_none());
    assert_eq!(sent[1]["method"], "session/new");
    assert_eq!(
        sent[1]["params"]["_meta"],
        json!({"fx": {"profileMcpServers": true}})
    );
    let args = std::fs::read_to_string(format!("{}.args", log.display())).unwrap();
    assert_eq!(args.trim(), "acp");
    // The backend, then the model from its list, the effort, and the mode
    // fx already reports (the first write after the session opened).
    assert_eq!(
        config_writes(&log),
        [
            json!(["provider", "codex"]),
            json!(["model", "gpt-6-astra"]),
            json!(["effort", "high"]),
            json!(["mode", "ask"])
        ]
    );
    let prompt = sent
        .iter()
        .find(|m| m["method"] == "session/prompt")
        .unwrap();
    assert!(prompt["params"].get("_meta").is_none());
    // Its output is the content's text; its usage the provider thread's.
    let command = items(&events, "command_execution");
    assert_eq!(command.last().unwrap().fields["output"], json!("hi\n"));
    assert!(events.iter().any(|e| matches!(e,
        ProviderEvent::ProviderThread { context_usage: Some(usage), native_title: Some(title), .. }
            if usage.used_tokens == 19549 && usage.max_tokens == Some(1_000_000) && title == "Run echo hi")));
}

#[tokio::test]
async fn fx_starts_at_medium_effort_in_the_runtime_modes_mode() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(FX, "fx_turn.json", &log, None);
    if let Some(provider) = spec.provider.as_mut() {
        // The session's own model, on its backend: nothing to write.
        provider.model = "fx-large".into();
    }
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    assert_eq!(
        config_writes(&log),
        [json!(["effort", "medium"]), json!(["mode", "full-access"])]
    );
}

#[tokio::test]
async fn fxs_failed_prompt_says_the_generic_text() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(FX, "fx_failed.json", &log, None);
    if let Some(provider) = spec.provider.as_mut() {
        provider.model = "fx-large".into();
    }
    let (events, _) = run(spec).await;
    let (status, failure) = terminal(&events);
    assert_eq!(status, TurnStatus::Failed);
    let failure = failure.expect("a failure");
    assert_eq!(failure.message, "Provider turn failed.");
    assert_eq!(failure.code, None);
}

/// The Claude control requests the CLI received (`request` of each).
fn claude_control_requests(log: &Path) -> Vec<Value> {
    received(log)
        .into_iter()
        .filter(|message| message["type"] == "control_request")
        .map(|message| message["request"].clone())
        .collect()
}

#[tokio::test]
async fn claude_mcp_sign_in_asks_the_cli_the_thread_keeps() {
    use crate::workspace::{ProviderMcpSignIn, ProviderMcpSignInOutcome};
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let (events, exit) = run(fake_spec(CLAUDE_AGENT, "claude_sign_in.json", &log, None)).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let (session, _) = native_thread(&events);
    let session_ref = crate::workspace::ProviderLiveSession {
        driver: CLAUDE_AGENT.into(),
        instance_id: "claude".into(),
        native_thread: session.clone(),
        app_thread: format!("thread:claude_sign_in.json:{}", log.display()),
        resume: None,
    };
    let processes = TEST_SERVERS.clone();

    // Start: the CLI's own sign-in page.
    let start = super::sign_in::run(
        &processes,
        &session_ref,
        &ProviderMcpSignIn::Start {
            server: "linear".into(),
        },
    )
    .await;
    assert_eq!(
        start,
        ProviderMcpSignInOutcome::AuthorizationUrl {
            authorization_url: Some("https://auth.example/authorize?state=abc".into())
        }
    );

    // Complete: the pasted address goes to the CLI normalized, then the server
    // reconnects.
    let complete = super::sign_in::run(
        &processes,
        &session_ref,
        &ProviderMcpSignIn::Complete {
            server: "linear".into(),
            callback_url: "127.0.0.1:4321/cb?code=1&state=abc".into(),
        },
    )
    .await;
    assert_eq!(complete, ProviderMcpSignInOutcome::Done);

    // A server the CLI reports connected needs no pasted address at all.
    let already = super::sign_in::run(
        &processes,
        &session_ref,
        &ProviderMcpSignIn::Complete {
            server: "github".into(),
            callback_url: "not an address".into(),
        },
    )
    .await;
    assert_eq!(already, ProviderMcpSignInOutcome::Done);

    // Reconnect after T3 signed a server in for its gateway.
    let reconnect = super::sign_in::run(
        &processes,
        &session_ref,
        &ProviderMcpSignIn::Reconnect {
            server: "linear".into(),
        },
    )
    .await;
    assert_eq!(reconnect, ProviderMcpSignInOutcome::Done);

    let requests = claude_control_requests(&log);
    assert!(
        requests
            .iter()
            .any(|request| request["subtype"] == "mcp_authenticate"
                && request["serverName"] == "linear"),
        "{requests:#?}"
    );
    assert!(
        requests
            .iter()
            .any(|request| request["subtype"] == "mcp_oauth_callback_url"
                && request["serverName"] == "linear"
                && request["callbackUrl"] == "http://127.0.0.1:4321/cb?code=1&state=abc"),
        "{requests:#?}"
    );
    assert!(
        !requests
            .iter()
            .any(|request| request["subtype"] == "mcp_oauth_callback_url"
                && request["serverName"] == "github"),
        "a connected server submits nothing: {requests:#?}"
    );
    assert_eq!(
        requests
            .iter()
            .filter(|request| request["subtype"] == "mcp_reconnect")
            .count(),
        2,
        "{requests:#?}"
    );

    // Once the CLI is gone, the session is no longer live: nothing is started
    // for it, and the sign-in says so.
    processes.claude.close(&session);
    let gone = super::sign_in::run(
        &processes,
        &session_ref,
        &ProviderMcpSignIn::Start {
            server: "linear".into(),
        },
    )
    .await;
    assert_eq!(gone, ProviderMcpSignInOutcome::NotLive);
    assert_eq!(
        claude_control_requests(&log)
            .iter()
            .filter(|request| request["subtype"] == "mcp_authenticate")
            .count(),
        1,
        "no control request reaches a CLI that is gone"
    );

    // An adapter without a native sign-in signs nothing in.
    let acp = crate::workspace::ProviderLiveSession {
        driver: PI.into(),
        ..session_ref
    };
    assert_eq!(
        super::sign_in::run(
            &processes,
            &acp,
            &ProviderMcpSignIn::Start {
                server: "linear".into()
            }
        )
        .await,
        ProviderMcpSignInOutcome::Unsupported
    );
}

#[tokio::test]
async fn codex_mcp_sign_in_asks_the_app_server_of_the_loaded_thread() {
    use crate::workspace::{ProviderMcpSignIn, ProviderMcpSignInOutcome};
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CODEX, "codex_sign_in.json", &log, None);
    if let Some(provider) = spec.provider.as_mut() {
        // The instance whose shared app-server keeps the thread loaded.
        provider.instance_id = "codex-sign-in".into();
    }
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let (native, _) = native_thread(&events);
    let session_ref = crate::workspace::ProviderLiveSession {
        driver: CODEX.into(),
        instance_id: "codex-sign-in".into(),
        native_thread: native.clone(),
        app_thread: format!("thread:codex_sign_in.json:{}", log.display()),
        resume: None,
    };
    let processes = TEST_SERVERS.clone();
    // A session naming an instance with no app-server running is not live.
    let absent = crate::workspace::ProviderLiveSession {
        instance_id: "absent-instance".into(),
        ..session_ref.clone()
    };
    assert_eq!(
        codex_sign_in_start(&processes, &absent).await,
        ProviderMcpSignInOutcome::NotLive
    );
    // A thread the app-server does not hold loaded is not asked.
    let unloaded = crate::workspace::ProviderLiveSession {
        native_thread: "01a1fbcd-0000-7000-8000-000000000000".into(),
        ..session_ref.clone()
    };
    assert_eq!(
        codex_sign_in_start(&processes, &unloaded).await,
        ProviderMcpSignInOutcome::Unsupported
    );

    // Start: the sign-in page Codex answers with, its redirect and state read.
    let started = codex_sign_in_start(&processes, &session_ref).await;
    assert_eq!(
        started,
        ProviderMcpSignInOutcome::AuthorizationUrl {
            authorization_url: Some(
                "https://auth.example/oauth/authorize?response_type=code&client_id=t3\
                 &redirect_uri=http%3A%2F%2F127.0.0.1%3A4321%2Fcallback&state=state-1"
                    .into()
            )
        }
    );
    // A server Codex already reports connected needs no sign-in.
    let already = super::sign_in::run(
        &processes,
        &session_ref,
        &ProviderMcpSignIn::Start {
            server: "github".into(),
        },
    )
    .await;
    assert_eq!(
        already,
        ProviderMcpSignInOutcome::AuthorizationUrl {
            authorization_url: None
        }
    );

    // Complete: Codex reported the sign-in finished (`mcpServer/oauthLogin/completed`)
    // when it answered the login request.
    let complete = super::sign_in::run(
        &processes,
        &session_ref,
        &ProviderMcpSignIn::Complete {
            server: "linear".into(),
            callback_url: "http://127.0.0.1:4321/callback?code=abc&state=state-1".into(),
        },
    )
    .await;
    assert_eq!(complete, ProviderMcpSignInOutcome::Done);
    // Nothing left to complete: the attempt is gone.
    let again = super::sign_in::run(
        &processes,
        &session_ref,
        &ProviderMcpSignIn::Complete {
            server: "linear".into(),
            callback_url: "http://127.0.0.1:4321/callback?code=abc&state=state-1".into(),
        },
    )
    .await;
    assert_eq!(
        again,
        ProviderMcpSignInOutcome::Refused {
            detail: "Start the sign-in to linear again.".into()
        }
    );

    // Reconnect after T3 signed a server in for its gateway: Codex reloads its
    // MCP servers.
    let reconnect = super::sign_in::run(
        &processes,
        &session_ref,
        &ProviderMcpSignIn::Reconnect {
            server: "linear".into(),
        },
    )
    .await;
    assert_eq!(reconnect, ProviderMcpSignInOutcome::Done);

    let sent = received(&log);
    let methods: Vec<&str> = sent
        .iter()
        .filter_map(|message| message["method"].as_str())
        .collect();
    assert!(
        methods
            .iter()
            .filter(|method| **method == "mcpServerStatus/list")
            .count()
            >= 2,
        "{methods:#?}"
    );
    assert!(methods.contains(&"mcpServer/oauth/login"), "{methods:#?}");
    assert!(methods.contains(&"config/mcpServer/reload"), "{methods:#?}");
    // Each request names the thread the sign-in binds to.
    for method in ["mcpServerStatus/list", "mcpServer/oauth/login"] {
        assert!(
            sent.iter()
                .filter(|message| message["method"] == method)
                .all(|message| message["params"]["threadId"] == native.as_str()),
            "{sent:#?}"
        );
    }
    // The login asked for `linear` only.
    assert!(
        sent.iter()
            .filter(|message| message["method"] == "mcpServer/oauth/login")
            .all(|message| message["params"]["name"] == "linear"),
        "{sent:#?}"
    );
}

#[tokio::test]
async fn codex_mcp_sign_in_loads_an_unloaded_thread_with_its_own_launch() {
    use crate::workspace::provider::{McpServer, ProviderTurn};
    use crate::workspace::{ProviderLiveResume, ProviderMcpSignIn, ProviderMcpSignInOutcome};
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CODEX, "codex_sign_in_resume.json", &log, None);
    if let Some(provider) = spec.provider.as_mut() {
        provider.instance_id = "codex-resume".into();
    }
    let app_thread = format!("thread:codex_sign_in_resume.json:{}", log.display());
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let (native, _) = native_thread(&events);
    let processes = TEST_SERVERS.clone();
    // The app-server unloads the thread once the turn is over, as it does when
    // the thread sits idle, or a detach unloads it.
    super::codex_server::unload_thread(&processes.codex, "codex-resume", &native);
    wait_for_received(&log, |message| message["method"] == "thread/unsubscribe").await;

    let target = crate::workspace::ProviderLiveSession {
        driver: CODEX.into(),
        instance_id: "codex-resume".into(),
        native_thread: native.clone(),
        app_thread: app_thread.clone(),
        resume: None,
    };
    // Without the thread's launch there is nothing to load it with: no session
    // is started for a sign-in, so the answer is unsupported.
    assert_eq!(
        codex_sign_in_start(&processes, &target).await,
        ProviderMcpSignInOutcome::Unsupported
    );

    // The thread's own turn launch, which the control plane composes: the T3
    // MCP server with the thread's credential, its model, its runtime mode.
    let with_launch = crate::workspace::ProviderLiveSession {
        resume: Some(Box::new(ProviderLiveResume {
            provider: ProviderTurn {
                driver: CODEX.into(),
                instance_id: "codex-resume".into(),
                model: "gpt-6.1-sol".into(),
                resume: Some(native.clone()),
                runtime_mode: "full-access".into(),
                app_thread_id: app_thread.clone(),
                mcp: Some(McpServer {
                    url: "http://127.0.0.1:9999/mcp".into(),
                    authorization: "Bearer thread-credential".into(),
                    browser_tools: false,
                    device_tools: false,
                }),
                ..ProviderTurn::default()
            },
        })),
        ..target.clone()
    };
    let started = codex_sign_in_start(&processes, &with_launch).await;
    assert_eq!(
        started,
        ProviderMcpSignInOutcome::AuthorizationUrl {
            authorization_url: Some(
                "https://auth.example/oauth/authorize?response_type=code&client_id=t3\
                 &redirect_uri=http%3A%2F%2F127.0.0.1%3A4321%2Fcallback&state=state-1"
                    .into()
            )
        }
    );
    // The resume named the same thread, with the launch the control plane sent
    // and no turns replayed; no process or session was started for it.
    let sent = received(&log);
    let resume = sent
        .iter()
        .find(|message| message["method"] == "thread/resume")
        .expect("the thread is loaded again");
    assert_eq!(resume["params"]["threadId"], json!(native));
    assert_eq!(resume["params"]["excludeTurns"], json!(true));
    // The shared app-server sign-in resume carries the thread's config only.
    assert!(resume["params"].get("cwd").is_none(), "{resume:#?}");
    assert!(resume["params"].get("model").is_none(), "{resume:#?}");
    assert_eq!(
        resume["params"]["config"]["shell_environment_policy.set.T3CODE_THREAD_ID"],
        json!(app_thread)
    );
    assert_eq!(
        resume["params"]["config"]["mcp_servers.t3-code"]["url"],
        json!("http://127.0.0.1:9999/mcp")
    );
    assert_eq!(
        resume["params"]["config"]["mcp_servers.t3-code"]["http_headers"]["Authorization"],
        json!("Bearer thread-credential")
    );
    // The first request was answered thread-not-found before the resume, and
    // asked again after it.
    let statuses: Vec<&Value> = sent
        .iter()
        .filter(|message| message["method"] == "mcpServerStatus/list")
        .collect();
    assert_eq!(statuses.len(), 2, "{sent:#?}");
    assert!(
        statuses[0]["id"].as_u64() < resume["id"].as_u64(),
        "the answer about the unloaded thread came first"
    );

    // The sign-in completes on the thread the resume loaded.
    let completed = super::sign_in::run(
        &processes,
        &with_launch,
        &ProviderMcpSignIn::Complete {
            server: "linear".into(),
            callback_url: "http://127.0.0.1:4321/callback?code=abc&state=state-1".into(),
        },
    )
    .await;
    assert_eq!(completed, ProviderMcpSignInOutcome::Done);
}

/// `mcpSignIn.start` of `linear` on a live session.
async fn codex_sign_in_start(
    processes: &std::sync::Arc<ProviderProcesses>,
    session: &crate::workspace::ProviderLiveSession,
) -> crate::workspace::ProviderMcpSignInOutcome {
    super::sign_in::run(
        processes,
        session,
        &crate::workspace::ProviderMcpSignIn::Start {
            server: "linear".into(),
        },
    )
    .await
}

/// Wait until the fake CLI has read a message matching `matches`, so a step of
/// the sign-in can be timed against what the CLI received.
async fn wait_for_received(log: &Path, matches: impl Fn(&Value) -> bool) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        if received(log).iter().any(&matches) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!(
        "the fake CLI never read the message; received: {:#?}",
        received(log)
    );
}

#[tokio::test]
async fn claude_mcp_sign_in_serves_the_cli_while_a_turn_runs() {
    use crate::workspace::{ProviderMcpSignIn, ProviderMcpSignInOutcome};
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let spec = fake_spec(CLAUDE_AGENT, "claude_sign_in_active_turn.json", &log, None);
    let (_cancel, cancelled) = oneshot::channel();
    let mut events = start(spec, cancelled, TEST_SERVERS.clone()).unwrap();
    // Read the turn until its CLI is mid-turn: the thread is named and the
    // assistant has answered, while the result is still to come.
    let mut seen: Vec<ProviderEvent> = Vec::new();
    let mut session = None;
    loop {
        let deadline = std::time::Duration::from_secs(60);
        let event = tokio::time::timeout(deadline, events.recv())
            .await
            .expect("the turn reports")
            .expect("the turn still runs");
        match event {
            TurnEvent::Provider(ProviderEvent::ProviderThread {
                native_thread_id, ..
            }) => {
                session = Some(native_thread_id.clone());
                seen.push(ProviderEvent::ProviderThread {
                    driver: CLAUDE_AGENT.into(),
                    native_thread_id,
                    resumed: false,
                    model: None,
                    opencode2: None,
                    native_title: None,
                    native_updated_at: None,
                    context_usage: None,
                    session_started: None,
                });
            }
            TurnEvent::Provider(event @ ProviderEvent::TurnItem { .. })
                if matches!(&event, ProviderEvent::TurnItem { item }
                if item.kind == "assistant_message" && item.status == "completed") =>
            {
                seen.push(event);
                break;
            }
            TurnEvent::Provider(event) => seen.push(event),
            other => panic!("unexpected event {other:?}"),
        }
    }
    let session = session.expect("the turn names its session");
    let target = crate::workspace::ProviderLiveSession {
        driver: CLAUDE_AGENT.into(),
        instance_id: "claude".into(),
        native_thread: session,
        app_thread: format!("thread:claude_sign_in_active_turn.json:{}", log.display()),
        resume: None,
    };
    let processes = TEST_SERVERS.clone();

    // The running turn's CLI answers the sign-in: nothing is started or
    // interrupted for it.
    let started = super::sign_in::run(
        &processes,
        &target,
        &ProviderMcpSignIn::Start {
            server: "linear".into(),
        },
    )
    .await;
    assert_eq!(
        started,
        ProviderMcpSignInOutcome::AuthorizationUrl {
            authorization_url: Some("https://auth.example/authorize?state=active".into())
        }
    );
    let completed = super::sign_in::run(
        &processes,
        &target,
        &ProviderMcpSignIn::Complete {
            server: "linear".into(),
            callback_url: "127.0.0.1:4321/cb?code=1&state=active".into(),
        },
    )
    .await;
    assert_eq!(completed, ProviderMcpSignInOutcome::Done);

    // The turn the sign-in used finishes on its own, with its text.
    loop {
        let deadline = std::time::Duration::from_secs(60);
        match tokio::time::timeout(deadline, events.recv())
            .await
            .expect("the turn finishes")
            .expect("the turn reports its exit")
        {
            TurnEvent::Exited(exit) => {
                assert!(exit.success, "{exit:?}");
                break;
            }
            TurnEvent::Provider(event) => seen.push(event),
            other => panic!("unexpected event {other:?}"),
        }
    }
    assert_eq!(terminal(&seen), (TurnStatus::Completed, None));
    assert_eq!(final_text(&seen), "Working.");
    let requests = claude_control_requests(&log);
    assert!(
        requests
            .iter()
            .any(|request| request["subtype"] == "mcp_authenticate"
                && request["serverName"] == "linear"),
        "{requests:#?}"
    );
    assert!(
        requests
            .iter()
            .any(|request| request["subtype"] == "mcp_oauth_callback_url"
                && request["callbackUrl"] == "http://127.0.0.1:4321/cb?code=1&state=active"),
        "{requests:#?}"
    );
}

#[tokio::test]
async fn claude_mcp_sign_in_started_while_idle_answers_in_the_next_turn() {
    use crate::workspace::{ProviderMcpSignIn, ProviderMcpSignInOutcome};
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    // A first turn ends and its CLI stays running for the thread.
    let (events, exit) = run(fake_spec(
        CLAUDE_AGENT,
        "claude_sign_in_handover.json",
        &log,
        None,
    ))
    .await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    assert_eq!(final_text(&events), "Idle.");
    let (session, _) = native_thread(&events);
    let target = crate::workspace::ProviderLiveSession {
        driver: CLAUDE_AGENT.into(),
        instance_id: "claude".into(),
        native_thread: session.clone(),
        app_thread: format!("thread:claude_sign_in_handover.json:{}", log.display()),
        resume: None,
    };
    let processes = TEST_SERVERS.clone();

    // Started while the CLI is idle: the fake CLI holds the answer.
    let sign_in = {
        let processes = processes.clone();
        let target = target.clone();
        tokio::spawn(async move {
            super::sign_in::run(
                &processes,
                &target,
                &ProviderMcpSignIn::Start {
                    server: "linear".into(),
                },
            )
            .await
        })
    };
    wait_for_received(&log, |message| {
        message["type"] == "control_request" && message["request"]["subtype"] == "mcp_authenticate"
    })
    .await;

    // The thread's next turn takes the CLI before the answer comes: the request
    // crosses to the turn's reader and is answered there, not lost.
    let (events2, exit2) = run(fake_spec(
        CLAUDE_AGENT,
        "claude_sign_in_handover.json",
        &log,
        Some(&session),
    ))
    .await;
    assert!(exit2.success, "{exit2:?}");
    assert_eq!(terminal(&events2), (TurnStatus::Completed, None));
    assert_eq!(final_text(&events2), "Continued.");
    let outcome = sign_in.await.unwrap();
    assert_eq!(
        outcome,
        ProviderMcpSignInOutcome::AuthorizationUrl {
            authorization_url: Some("https://auth.example/authorize?state=handover".into())
        }
    );

    // The request arrived while the CLI was idle (before the second turn's
    // prompt), and one CLI served both: the same process read it and the
    // prompt.
    let messages: Vec<Value> = std::fs::read_to_string(format!("{}.messages", log.display()))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    let parse = |message: &Value| {
        serde_json::from_str::<Value>(message["line"].as_str().unwrap()).unwrap_or(Value::Null)
    };
    let authenticates: Vec<usize> = messages
        .iter()
        .enumerate()
        .filter(|(_, message)| {
            let line = parse(message);
            line["type"] == "control_request" && line["request"]["subtype"] == "mcp_authenticate"
        })
        .map(|(at, _)| at)
        .collect();
    assert_eq!(
        authenticates.len(),
        1,
        "one start, one request: {messages:#?}"
    );
    let prompts: Vec<usize> = messages
        .iter()
        .enumerate()
        .filter(|(_, message)| parse(message)["type"] == "user")
        .map(|(at, _)| at)
        .collect();
    assert_eq!(prompts.len(), 2, "two turns asked: {messages:#?}");
    assert!(
        authenticates[0] < prompts[1],
        "the request arrived while the CLI was idle"
    );
    assert_eq!(
        messages[authenticates[0]]["pid"], messages[prompts[1]]["pid"],
        "one CLI served the request and the next turn"
    );
}

#[tokio::test]
async fn claude_mcp_sign_in_is_not_completed_in_a_replacement_cli() {
    use crate::workspace::{ProviderMcpSignIn, ProviderMcpSignInOutcome};
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    // The same fixture session id runs concurrently in the sign-in test.
    // Replacing this thread's CLI must only affect its own process registry.
    let processes = std::sync::Arc::new(ProviderProcesses::default());
    let run_here = |spec| async {
        let (_cancel, cancelled) = oneshot::channel();
        collect(start(spec, cancelled, processes.clone()).unwrap()).await
    };
    let (events, exit) = run_here(fake_spec(CLAUDE_AGENT, "claude_sign_in.json", &log, None)).await;
    assert!(exit.success, "{exit:?}");
    let (session, _) = native_thread(&events);
    let target = crate::workspace::ProviderLiveSession {
        driver: CLAUDE_AGENT.into(),
        instance_id: "claude".into(),
        native_thread: session.clone(),
        app_thread: format!("thread:claude_sign_in.json:{}", log.display()),
        resume: None,
    };
    let started = super::sign_in::run(
        &processes,
        &target,
        &ProviderMcpSignIn::Start {
            server: "linear".into(),
        },
    )
    .await;
    assert!(matches!(
        started,
        ProviderMcpSignInOutcome::AuthorizationUrl {
            authorization_url: Some(_)
        }
    ));

    // A turn launched differently starts a new CLI for the same session: the
    // one the sign-in started in is closed.
    let mut spec = fake_spec(CLAUDE_AGENT, "claude_sign_in.json", &log, Some(&session));
    if let Some(provider) = spec.provider.as_mut() {
        provider.launch_args.push("--another-launch".into());
    }
    let (events2, exit2) = run_here(spec).await;
    assert!(exit2.success, "{exit2:?}");
    assert_eq!(terminal(&events2), (TurnStatus::Completed, None));

    // The replacement CLI never receives the old sign-in's callback address.
    let completed = super::sign_in::run(
        &processes,
        &target,
        &ProviderMcpSignIn::Complete {
            server: "linear".into(),
            callback_url: "127.0.0.1:4321/cb?code=1&state=abc".into(),
        },
    )
    .await;
    assert_eq!(
        completed,
        ProviderMcpSignInOutcome::Refused {
            detail: "Start the sign-in to linear again.".into()
        }
    );
    assert!(
        !claude_control_requests(&log)
            .iter()
            .any(|request| request["subtype"] == "mcp_oauth_callback_url"),
        "the callback address is the initiating CLI's"
    );

    // Signing in again in the replacement CLI works: a new start is bound to
    // it, and completes there.
    let started = super::sign_in::run(
        &processes,
        &target,
        &ProviderMcpSignIn::Start {
            server: "linear".into(),
        },
    )
    .await;
    assert!(matches!(
        started,
        ProviderMcpSignInOutcome::AuthorizationUrl {
            authorization_url: Some(_)
        }
    ));
    let completed = super::sign_in::run(
        &processes,
        &target,
        &ProviderMcpSignIn::Complete {
            server: "linear".into(),
            callback_url: "127.0.0.1:4321/cb?code=1&state=abc".into(),
        },
    )
    .await;
    assert_eq!(completed, ProviderMcpSignInOutcome::Done);
}

#[tokio::test]
async fn codex_mcp_sign_in_reports_a_refused_sign_in() {
    use crate::workspace::{ProviderMcpSignIn, ProviderMcpSignInOutcome};
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CODEX, "codex_sign_in_refused.json", &log, None);
    if let Some(provider) = spec.provider.as_mut() {
        provider.instance_id = "codex-sign-in-refused".into();
    }
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    let (native, _) = native_thread(&events);
    let session_ref = crate::workspace::ProviderLiveSession {
        driver: CODEX.into(),
        instance_id: "codex-sign-in-refused".into(),
        native_thread: native,
        app_thread: format!("thread:codex_sign_in_refused.json:{}", log.display()),
        resume: None,
    };
    let processes = TEST_SERVERS.clone();
    assert!(matches!(
        codex_sign_in_start(&processes, &session_ref).await,
        ProviderMcpSignInOutcome::AuthorizationUrl {
            authorization_url: Some(_)
        }
    ));
    // Codex reports the user refused it (`mcpServer/oauthLogin/completed` with
    // `success: false`).
    let complete = super::sign_in::run(
        &processes,
        &session_ref,
        &ProviderMcpSignIn::Complete {
            server: "linear".into(),
            callback_url: "http://127.0.0.1:4321/callback?code=abc&state=state-1".into(),
        },
    )
    .await;
    assert_eq!(
        complete,
        ProviderMcpSignInOutcome::Refused {
            detail: "linear didn't accept the sign-in. Start again.".into()
        }
    );
}

/// The T3 endpoint and user servers a routed turn is given.
fn routed_provider_mcp() -> (McpServer, Vec<ProviderMcpServer>) {
    (
        McpServer {
            url: "http://127.0.0.1:9/mcp".into(),
            authorization: "Bearer t3-session".into(),
            browser_tools: false,
            device_tools: false,
        },
        vec![
            ProviderMcpServer {
                name: "linear".into(),
                transport: json!({
                    "type": "http",
                    "url": "http://127.0.0.1:9/mcp/up/linear",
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
    )
}

fn with_routed_mcp(provider: &mut ProviderTurn, fingerprint: &str) {
    let (mcp, servers) = routed_provider_mcp();
    provider.mcp = Some(mcp);
    provider.mcp_servers = servers;
    provider.mcp_fingerprint = fingerprint.into();
}

#[tokio::test]
async fn claude_emits_routed_and_configured_servers_in_mcp_set_servers() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CLAUDE_AGENT, "claude_turn.json", &log, None);
    with_routed_mcp(spec.provider.as_mut().unwrap(), "fp-a");
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let request = received(&log)
        .into_iter()
        .find(|m| {
            m.get("type") == Some(&json!("control_request"))
                && m["request"]["subtype"] == json!("mcp_set_servers")
        })
        .expect("mcp_set_servers");
    assert_eq!(
        request["request"]["servers"]["linear"],
        json!({"type": "http", "url": "http://127.0.0.1:9/mcp/up/linear",
            "headers": {"Authorization": "Bearer t3-session"}})
    );
    assert_eq!(
        request["request"]["servers"]["docs"],
        json!({"type": "stdio", "command": "docs-mcp", "args": ["--stdio"],
            "env": {"DOCS_TOKEN": "configured"}})
    );
    assert_eq!(
        request["request"]["servers"]["t3-code"]["url"],
        json!("http://127.0.0.1:9/mcp")
    );
}

#[tokio::test]
async fn a_changed_mcp_route_starts_a_new_claude_cli() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CLAUDE_AGENT, "claude_turn.json", &log, None);
    let thread = spec.provider.as_ref().unwrap().app_thread_id.clone();
    with_routed_mcp(spec.provider.as_mut().unwrap(), "fp-a");
    let (first, exit) = run(spec).await;
    assert!(exit.success, "{first:#?}");
    let session = native_thread(&first).0;
    let mut second = fake_spec(
        CLAUDE_AGENT,
        "claude_resume_route.json",
        &log,
        Some(&session),
    );
    let provider = second.provider.as_mut().unwrap();
    provider.app_thread_id = thread;
    with_routed_mcp(provider, "fp-b");
    provider.mcp_servers[0].transport["url"] = json!("http://127.0.0.1:9/mcp/up/other");
    let (second_events, exit) = run(second).await;
    assert!(exit.success, "{second_events:#?}");
    let launches = std::fs::read_to_string(format!("{}.launch", log.display())).unwrap();
    assert_eq!(
        launches.lines().count(),
        2,
        "a changed route must not reuse the old CLI"
    );
    let set_servers: Vec<Value> = received(&log)
        .into_iter()
        .filter(|m| m["request"]["subtype"] == json!("mcp_set_servers"))
        .map(|m| m["request"]["servers"].clone())
        .collect();
    assert_eq!(set_servers.len(), 2);
    assert_eq!(
        set_servers[1]["linear"]["url"],
        json!("http://127.0.0.1:9/mcp/up/other")
    );
}

#[tokio::test]
async fn codex_emits_routed_and_configured_servers_in_thread_config() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CODEX, "codex_turn.json", &log, None);
    spec.provider.as_mut().unwrap().instance_id = format!("codex-{}", uuid::Uuid::new_v4());
    with_routed_mcp(spec.provider.as_mut().unwrap(), "fp-a");
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let thread_start = received(&log)
        .into_iter()
        .find(|m| m["method"] == json!("thread/start"))
        .expect("thread/start");
    let config = &thread_start["params"]["config"];
    assert_eq!(
        config["mcp_servers.linear"],
        json!({"url": "http://127.0.0.1:9/mcp/up/linear",
            "http_headers": {"Authorization": "Bearer t3-session"}})
    );
    assert_eq!(
        config["mcp_servers.docs"],
        json!({"command": "docs-mcp", "args": ["--stdio"],
            "env": {"DOCS_TOKEN": "configured"}})
    );
    assert_eq!(
        config["mcp_servers.t3-code"]["http_headers"]["Authorization"],
        json!("Bearer t3-session")
    );
}

#[tokio::test]
async fn acp_emits_routed_and_configured_servers_to_the_agent() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(ACP_REGISTRY, "acp_turn.json", &log, None);
    with_routed_mcp(spec.provider.as_mut().unwrap(), "fp-a");
    let (events, exit) = run(spec).await;
    assert!(exit.success, "{exit:?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let new_session = received(&log)
        .into_iter()
        .find(|m| m["method"] == json!("session/new"))
        .expect("session/new");
    let servers = new_session["params"]["mcpServers"].as_array().unwrap();
    let names: Vec<&str> = servers
        .iter()
        .filter_map(|server| server["name"].as_str())
        .collect();
    assert_eq!(names, ["t3-code", "linear", "docs"]);
    assert_eq!(servers[1]["args"], json!(["acp-mcp-bridge"]));
    assert_eq!(
        servers[2]["env"],
        json!([{"name": "DOCS_TOKEN", "value": "configured"}])
    );
}

#[tokio::test]
async fn opencode_registers_routed_and_configured_servers_on_its_own_server() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("oc.log");
    let mut spec = opencode_spec(dir.path(), "opencode_turn.json", &log);
    with_routed_mcp(spec.provider.as_mut().unwrap(), "fp-a");
    let (events, exit) = run_opencode(spec).await;
    assert!(exit.success, "{events:#?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let added: Vec<Value> = opencode_requests(&log)
        .into_iter()
        .filter(|r| r["method"] == json!("POST") && r["path"] == json!("/mcp"))
        .map(|r| r["body"].clone())
        .collect();
    let linear = added
        .iter()
        .find(|body| body["name"] == json!("linear"))
        .expect("linear registered");
    assert_eq!(
        linear["config"],
        json!({"type": "remote", "url": "http://127.0.0.1:9/mcp/up/linear",
            "headers": {"Authorization": "Bearer t3-session"}})
    );
    let docs = added
        .iter()
        .find(|body| body["name"] == json!("docs"))
        .expect("docs registered");
    assert_eq!(
        docs["config"],
        json!({"type": "local", "command": ["docs-mcp", "--stdio"],
            "environment": {"DOCS_TOKEN": "configured"}})
    );
}

#[tokio::test]
async fn opencode2_registers_user_servers_under_thread_names_and_allows_them() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("oc2.log");
    let processes = std::sync::Arc::new(ProviderProcesses::default());
    let (_cancel, cancelled) = oneshot::channel();
    let mut spec = opencode2_spec(dir.path(), "opencode2_turn.json", &log);
    let thread = spec.provider.as_ref().unwrap().app_thread_id.clone();
    with_routed_mcp(spec.provider.as_mut().unwrap(), "fp-a");
    let (events, exit) = collect(start(spec, cancelled, processes.clone()).unwrap()).await;
    stop_opencode2(&processes).await;
    assert!(exit.success, "{events:#?}");
    assert_eq!(terminal(&events), (TurnStatus::Completed, None));
    let prefix = {
        use sha2::{Digest, Sha256};
        format!(
            "t3u-{}",
            &hex::encode(Sha256::digest(thread.as_bytes()))[..8]
        )
    };
    let requests = opencode_requests(&log);
    let linear_name = format!("{prefix}-linear");
    let path = format!("/api/experimental/mcp/{linear_name}");
    let put = requests
        .iter()
        .find(|r| r["method"] == json!("PUT") && r["path"] == json!(path))
        .expect("user server registered");
    assert_eq!(
        put["body"]["config"],
        json!({"type": "remote", "url": "http://127.0.0.1:9/mcp/up/linear",
            "headers": {"Authorization": "Bearer t3-session"}})
    );
    let session = requests
        .iter()
        .find(|r| r["method"] == json!("POST") && r["path"] == json!("/api/session"))
        .expect("session created");
    let rules = session["body"]["permissions"].as_array().unwrap();
    assert!(rules.iter().any(|r| {
        r["action"] == json!(format!("{linear_name}_*")) && r["effect"] == json!("allow")
    }));
}

/// An unanswered thread/sample must not absorb the child completion that
/// arrives after its parent has finished.
#[tokio::test]
async fn codex_subagent_wakes_while_a_prompt_suggestion_is_pending() {
    let processes = std::sync::Arc::new(ProviderProcesses::default());
    let mut wakes = processes.take_wakes().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("in.jsonl");
    let mut spec = fake_spec(CODEX, "codex_subagent_wake.json", &log, None);
    // Gate child completion on the sample request rather than on a timer.
    let mut scenario: Value = serde_json::from_slice(
        &std::fs::read(fixtures().join("codex_subagent_wake.json")).unwrap(),
    )
    .unwrap();
    let pause = scenario["steps"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|step| step.get("sleep").is_some())
        .unwrap();
    *pause = json!({"expect": "thread/sample"});
    let path = dir.path().join("scenario.json");
    std::fs::write(&path, scenario.to_string()).unwrap();
    spec.env[0].1 = path.display().to_string();
    spec.turn_id = format!("wake-{}", uuid::Uuid::new_v4());
    let provider = spec.provider.as_mut().unwrap();
    provider.app_thread_id = "thread:parent".into();
    provider.prompt_suggestions = true;
    let (_cancel, cancelled) = oneshot::channel();
    let (first, exit) = collect(start(spec, cancelled, processes.clone()).unwrap()).await;
    assert!(exit.success, "{first:#?}");
    assert_eq!(terminal(&first).0, TurnStatus::Completed);
    let wake = tokio::time::timeout(std::time::Duration::from_secs(5), wakes.recv())
        .await
        .expect("the child wakes the parent despite the pending sample")
        .unwrap();
    assert_eq!(wake.driver, CODEX);
    assert_eq!(wake.app_thread_id, "thread:parent");
}

#[tokio::test]
async fn prompt_suggestions_follow_the_completed_turn() {
    for (driver, fixture) in [
        (CODEX, "codex_turn.json"),
        (CLAUDE_AGENT, "claude_turn.json"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("in.jsonl");
        let mut spec = fake_spec(driver, fixture, &log, None);
        spec.turn_id = format!("suggest-{driver}");
        spec.provider.as_mut().unwrap().prompt_suggestions = true;
        let mut scenario: Value =
            serde_json::from_slice(&std::fs::read(fixtures().join(fixture)).unwrap()).unwrap();
        let steps = scenario["steps"].as_array_mut().unwrap();
        if driver == CODEX {
            steps.push(json!({"expect":"thread/sample"}));
            steps.push(json!({"send":{"id":"$id","result":{"text":"Next step"}}}));
        } else {
            steps.push(json!({"send":{"type":"prompt_suggestion","suggestion":"Next step"}}));
        }
        let path = dir.path().join("scenario.json");
        std::fs::write(&path, scenario.to_string()).unwrap();
        spec.env[0].1 = path.display().to_string();
        let processes = std::sync::Arc::new(ProviderProcesses::default());
        let mut idle = processes.take_idle_events().unwrap();
        let (_cancel, cancelled) = oneshot::channel();
        let (events, exit) = collect(start(spec, cancelled, processes.clone()).unwrap()).await;
        assert!(exit.success, "{exit:?}");
        assert_eq!(terminal(&events).0, TurnStatus::Completed);
        let suggestion = tokio::time::timeout(std::time::Duration::from_secs(5), idle.recv())
            .await
            .unwrap()
            .unwrap()
            .event;
        if driver == CODEX {
            let sent = received(&log);
            let sample = sent
                .iter()
                .find(|m| m["method"] == "thread/sample")
                .unwrap();
            assert!(sample["params"]["expectedTurnId"].is_string());
            assert_eq!(sample["params"]["turnTrigger"], "automation");
        } else {
            assert!(received(&log)
                .iter()
                .any(|m| m["request"]["promptSuggestions"] == true));
        }
        assert!(
            matches!(suggestion,ProviderEvent::PromptSuggestion{run_id,text} if run_id==format!("suggest-{driver}") && text=="Next step")
        );
    }
}

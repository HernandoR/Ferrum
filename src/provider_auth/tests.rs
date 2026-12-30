//! `provider.auth.*` over fake `claude` and `codex` CLIs, the way the client
//! runtime calls them (`packages/client-runtime/src/state/server.ts`).
use super::*;
use std::path::Path;
use std::time::Duration;
use tokio::sync::mpsc;

/// `claude auth login|status|logout` against a state folder: the code page
/// link on stdout, the localhost link through `$BROWSER`, and a paste prompt
/// unless `local` exists (then it waits for `callback`, as the localhost
/// redirect would arrive).
const FAKE_CLAUDE: &str = r#"#!/bin/sh
state="$FAKE_STATE"
printf '%s\n' "$*" >> "$state/calls"
case "$1 $2" in
"auth login")
  printf '%s' "$$" > "$state/claude-pid"
  printf '%s' "$BROWSER" > "$state/browser"
  if [ -f "$state/print-first" ]; then
    echo 'https://claude.ai/oauth/authorize?code=true'
    sleep 0.25
  fi
  if [ "$BROWSER" != true ]; then
    "$BROWSER" 'https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54545%2Fcallback'
  fi
  echo "Opening browser to sign in..."
  echo "If the browser didn't open, visit:"
  echo 'https://claude.ai/oauth/authorize?code=true&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback'
  if [ -f "$state/local" ]; then
    while [ ! -f "$state/callback" ]; do sleep 0.05; done
  else
    printf 'Paste code here if prompted > '
    read -r code || exit 1
    printf '%s' "$code" > "$state/code"
    [ "$code" = good-code ] || exit 1
  fi
  touch "$state/signed-in"
  echo "Login successful."
  ;;
"auth status")
  if [ -f "$state/signed-in" ]; then echo '{"loggedIn":true,"authMethod":"claude.ai"}'; else echo '{"loggedIn":false}'; exit 1; fi
  ;;
"auth logout")
  rm -f "$state/signed-in"
  echo "Successfully logged out from your Anthropic account."
  ;;
*) exit 2 ;;
esac
"#;

/// `codex app-server`'s account methods. A ChatGPT login completes once the
/// test writes `complete` (its content is `ok` or an error message).
const FAKE_CODEX: &str = r#"#!/usr/bin/env python3
import json, os, sys, threading, time
state = os.environ["FAKE_STATE"]
out = threading.Lock()
def send(message):
    with out:
        sys.stdout.write(json.dumps(message) + "\n")
        sys.stdout.flush()
def path(name):
    return os.path.join(state, name)
def complete_later(login_id):
    while not os.path.exists(path("complete")):
        time.sleep(0.05)
    text = open(path("complete")).read()
    if text == "ok":
        open(path("signed-in"), "w").close()
        send({"method": "account/login/completed", "params": {"loginId": "other", "success": False, "error": "x"}})
        send({"method": "account/login/completed", "params": {"loginId": login_id, "success": True, "error": None}})
    else:
        send({"method": "account/login/completed", "params": {"loginId": login_id, "success": False, "error": text}})
with open(path("pid"), "w") as pid:
    pid.write(str(os.getpid()))
for line in sys.stdin:
    message = json.loads(line)
    with open(path("calls"), "a") as calls:
        calls.write(message.get("method", "") + " " + json.dumps(message.get("params", "<none>")) + "\n")
    rid = message.get("id")
    method = message.get("method")
    if rid is None:
        continue
    if method == "initialize":
        send({"id": rid, "result": {"userAgent": "codex_cli_rs/0.99.0"}})
    elif method == "account/login/start":
        kind = message["params"]["type"]
        if kind == "chatgptDeviceCode":
            if os.path.exists(path("refuse-device-code")):
                send({"id": rid, "error": {"code": -32603, "message": "device code request failed with status 404"}})
                continue
            send({"id": rid, "result": {"type": "chatgptDeviceCode", "loginId": "device-1", "verificationUrl": "https://auth.openai.com/codex/device", "userCode": " ABCD-1234 "}})
            threading.Thread(target=complete_later, args=("device-1",), daemon=True).start()
        elif kind == "chatgpt":
            send({"id": rid, "result": {"type": "chatgpt", "loginId": "browser-1", "authUrl": open(path("auth-url")).read() if os.path.exists(path("auth-url")) else "https://auth.openai.com/oauth/authorize?client_id=x"}})
            threading.Thread(target=complete_later, args=("browser-1",), daemon=True).start()
        elif kind == "apiKey":
            if message["params"]["apiKey"] == "sk-good":
                open(path("signed-in"), "w").close()
                send({"id": rid, "result": {"type": "apiKey"}})
            else:
                send({"id": rid, "error": {"code": -32600, "message": "bad key sk-bad"}})
    elif method == "account/read":
        account = {"type": "chatgpt", "email": "a@example.com", "planType": "plus"} if os.path.exists(path("signed-in")) else None
        send({"id": rid, "result": {"account": account, "requiresOpenaiAuth": True}})
    elif method == "account/logout":
        if os.path.exists(path("signed-in")):
            os.remove(path("signed-in"))
        send({"id": rid, "result": {}})
    elif method == "account/login/cancel":
        send({"id": rid, "result": {"status": "canceled"}})
    else:
        send({"id": rid, "error": {"code": -32601, "message": "unknown"}})
"#;

struct Fixture {
    _dir: tempfile::TempDir,
    state: Arc<AppState>,
    fake: std::path::PathBuf,
}

fn script(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::write(path, body).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

impl Fixture {
    /// A server whose `claude` and `codex` instances run the fakes.
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(&dir.path().join("home"), Vec::new())
            .await
            .unwrap();
        let fake = dir.path().join("fake");
        std::fs::create_dir_all(&fake).unwrap();
        script(&fake.join("claude"), FAKE_CLAUDE);
        script(&fake.join("codex"), FAKE_CODEX);
        let environment =
            json!([{"name":"FAKE_STATE","value":fake.display().to_string(),"sensitive":false}]);
        let instance = |driver: &str, binary: &str| {
            json!({"driver":driver,"enabled":true,"environment":environment,
                   "config":{"binaryPath":fake.join(binary).display().to_string(),"homePath":fake.join(format!("{driver}-home")).display().to_string()}})
        };
        state
            .settings
            .update(
                &json!({"patch":{"providerInstances":{
                    "claudeAgent": instance("claudeAgent", "claude"),
                    "codex": instance("codex", "codex"),
                }}}),
                false,
            )
            .unwrap();
        Self {
            _dir: dir,
            state,
            fake,
        }
    }

    /// A server whose Claude CLI lives only in its vendor install directory,
    /// installed after the server captured its environment.
    #[cfg(unix)]
    async fn with_vendor_claude() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("home");
        let fake = root.join(".local/bin");
        std::fs::create_dir_all(&fake).unwrap();
        let state = AppState::new(&root, Vec::new()).await.unwrap();
        let path = std::env::var_os("PATH").unwrap_or_default();
        let path = std::env::join_paths(
            std::env::split_paths(&path).filter(|dir| !dir.join("claude").exists()),
        )
        .unwrap();
        let environment = json!([
            {"name":"FAKE_STATE","value":fake.display().to_string(),"sensitive":false},
            {"name":"HOME","value":root.display().to_string(),"sensitive":false},
            {"name":"PATH","value":path.to_string_lossy(),"sensitive":false},
        ]);
        let claude = json!({
            "driver":"claudeAgent",
            "enabled":true,
            "environment":environment,
            "config":{
                "binaryPath":"claude",
                "homePath":root.join("claude-home").display().to_string()
            }
        });
        state
            .settings
            .update(
                &json!({"patch":{"providerInstances":{"claudeAgent":claude}}}),
                false,
            )
            .unwrap();
        Self {
            _dir: dir,
            state,
            fake,
        }
    }

    async fn call(&self, owner: &str, method: &str, params: Value) -> Result<Value, Value> {
        match rpc(&self.state, owner, method, &params, |_| async {}).await {
            Some(Reply::Success(value)) => Ok(value),
            Some(Reply::Failure(error)) => Err(error["error"].clone()),
            other => panic!("{method}: {:?}", other.map(|r| r.frame(&json!(1)))),
        }
    }

    /// `provider.auth.subscribe` as `owner`, streaming into the receiver.
    fn subscribe(&self, owner: &str, instance_id: &str) -> mpsc::UnboundedReceiver<Value> {
        let (tx, rx) = mpsc::unbounded_channel();
        let state = self.state.clone();
        let owner = owner.to_owned();
        let params = json!({"instanceId": instance_id});
        tokio::spawn(async move {
            let reply = rpc(
                &state,
                &owner,
                "provider.auth.subscribe",
                &params,
                |values| {
                    let tx = tx.clone();
                    async move {
                        for value in values.as_array().cloned().unwrap_or_default() {
                            let _ = tx.send(value);
                        }
                    }
                },
            )
            .await;
            if let Some(Reply::Failure(error)) = reply {
                let _ = tx.send(json!({"failure": error}));
            }
        });
        rx
    }

    fn calls(&self) -> String {
        std::fs::read_to_string(self.fake.join("calls")).unwrap_or_default()
    }
}

/// The next streamed state in `phase`, skipping the ones before it.
async fn next_in(states: &mut mpsc::UnboundedReceiver<Value>, phase: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let state = states.recv().await.expect("the stream stays open");
            if state["phase"] == phase {
                return state;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no {phase} state"))
}

/// Every state matches the client's `ProviderAuthState` schema
/// (`packages/contracts/src/providerSetup.ts`).
fn assert_wire_state(state: &Value) {
    let object = state.as_object().expect("an object");
    for key in [
        "instanceId",
        "phase",
        "flowId",
        "authorizationUrl",
        "expiresAt",
        "message",
    ] {
        assert!(object.contains_key(key), "{key} in {state}");
    }
    assert!(matches!(
        state["phase"].as_str(),
        Some("idle" | "starting" | "waiting" | "verifying" | "succeeded" | "failed" | "cancelled")
    ));
    assert_eq!(state["credentialOwner"], "provider");
    for nullable in ["flowId", "authorizationUrl", "expiresAt", "message"] {
        assert!(
            state[nullable].is_null() || state[nullable].is_string(),
            "{nullable} in {state}"
        );
    }
    if let Some(url) = state["authorizationUrl"].as_str() {
        assert!(url.starts_with("https://") || url.starts_with("http://"));
    }
    for method in state["methods"].as_array().expect("methods") {
        assert!(matches!(
            method["type"].as_str(),
            Some("agent" | "terminal" | "credentials")
        ));
        assert!(method["description"].is_null() || method["description"].is_string());
    }
    let interaction = &state["interaction"];
    match interaction["type"].as_str() {
        None => assert!(interaction.is_null()),
        Some("browser") => {
            assert!(interaction["url"].is_string());
            assert!(interaction["requiresConsent"].is_boolean());
            assert!(interaction["acceptsCallback"].is_boolean());
        }
        Some("deviceCode") => {
            assert!(interaction["url"].is_string());
            assert!(!interaction["userCode"].as_str().unwrap().trim().is_empty());
        }
        Some("credentials") => assert!(interaction["fields"].is_array()),
        Some(other) => panic!("unexpected interaction {other}"),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn claude_sign_in_reads_prefixed_ansi_link_from_stdout() {
    let fixture = Fixture::new().await;
    let url = "https://claude.ai/oauth/authorize?code=true&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback";
    script(
        &fixture.fake.join("claude"),
        &format!(
            r#"#!/bin/sh
state="$FAKE_STATE"
case "$1 $2" in
"auth login")
  printf '\033[36mOpen this link: %s\033[0m\n' '{url}'
  printf 'Paste code here if prompted > '
  read -r code || exit 1
  printf '%s' "$code" > "$state/code"
  [ "$code" = good-code ] || exit 1
  touch "$state/signed-in"
  ;;
"auth status")
  if [ -f "$state/signed-in" ]; then echo '{{"loggedIn":true}}'; else echo '{{"loggedIn":false}}'; exit 1; fi
  ;;
*) exit 2 ;;
esac
"#
        ),
    );
    let mut states = fixture.subscribe("owner", "claudeAgent");
    next_in(&mut states, "idle").await;
    fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"claudeAgent"}),
        )
        .await
        .unwrap();
    let waiting = next_in(&mut states, "waiting").await;
    assert_eq!(waiting["interaction"]["url"], url);
    assert_eq!(waiting["interaction"]["acceptsCallback"], true);
    fixture
        .call(
            "owner",
            "provider.auth.complete",
            json!({
                "instanceId":"claudeAgent",
                "flowId":waiting["flowId"],
                "callbackUrl":"good-code"
            }),
        )
        .await
        .unwrap();
    next_in(&mut states, "succeeded").await;
    assert_eq!(
        std::fs::read_to_string(fixture.fake.join("code")).unwrap(),
        "good-code"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn claude_on_this_machine_falls_back_to_printed_link_when_helper_is_skipped() {
    let fixture = Fixture::new().await;
    let url =
        "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54545%2Fcallback";
    script(
        &fixture.fake.join("claude"),
        &format!(
            r#"#!/bin/sh
state="$FAKE_STATE"
case "$1 $2" in
"auth login")
  printf '\033[33mOpen this link: %s\033[0m\n' '{url}'
  while [ ! -f "$state/callback" ]; do sleep 0.05; done
  touch "$state/signed-in"
  ;;
"auth status")
  if [ -f "$state/signed-in" ]; then echo '{{"loggedIn":true}}'; else echo '{{"loggedIn":false}}'; exit 1; fi
  ;;
*) exit 2 ;;
esac
"#
        ),
    );
    let mut states = fixture.subscribe("owner", "claudeAgent");
    fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"claudeAgent","methodId":"console","callbackMode":"server"}),
        )
        .await
        .unwrap();
    let waiting = next_in(&mut states, "waiting").await;
    assert_eq!(waiting["interaction"]["url"], url);
    assert_eq!(waiting["interaction"]["acceptsCallback"], false);
    std::fs::write(fixture.fake.join("callback"), "").unwrap();
    next_in(&mut states, "succeeded").await;
}

#[cfg(unix)]
#[tokio::test]
async fn claude_on_this_machine_accepts_pasted_code_when_helper_is_skipped_for_code_page() {
    let fixture = Fixture::new().await;
    let url = "https://claude.ai/oauth/authorize?code=true&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback";
    script(
        &fixture.fake.join("claude"),
        &format!(
            r#"#!/bin/sh
state="$FAKE_STATE"
case "$1 $2" in
"auth login")
  printf '\033[36mIf the browser did not open, visit: %s\033[0m\n' '{url}'
  printf 'Paste code here if prompted > '
  read -r code || exit 1
  [ "$code" = good-code ] || exit 1
  touch "$state/signed-in"
  ;;
"auth status")
  if [ -f "$state/signed-in" ]; then echo '{{"loggedIn":true}}'; else echo '{{"loggedIn":false}}'; exit 1; fi
  ;;
*) exit 2 ;;
esac
"#
        ),
    );
    let mut states = fixture.subscribe("owner", "claudeAgent");
    fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"claudeAgent","methodId":"console","callbackMode":"server"}),
        )
        .await
        .unwrap();
    let waiting = next_in(&mut states, "waiting").await;
    assert_eq!(waiting["interaction"]["url"], url);
    assert_eq!(waiting["interaction"]["acceptsCallback"], true);
    fixture
        .call(
            "owner",
            "provider.auth.complete",
            json!({
                "instanceId":"claudeAgent",
                "flowId":waiting["flowId"],
                "callbackUrl":"good-code"
            }),
        )
        .await
        .unwrap();
    next_in(&mut states, "succeeded").await;
}

#[cfg(unix)]
#[tokio::test]
async fn claude_sign_in_finds_vendor_install_dir_without_a_shell_restart() {
    let fixture = Fixture::with_vendor_claude().await;
    script(&fixture.fake.join("claude"), FAKE_CLAUDE);
    let mut states = fixture.subscribe("owner", "claudeAgent");
    next_in(&mut states, "idle").await;

    let started = fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"claudeAgent"}),
        )
        .await
        .unwrap();
    let waiting = next_in(&mut states, "waiting").await;
    fixture
        .call(
            "owner",
            "provider.auth.complete",
            json!({
                "instanceId":"claudeAgent",
                "flowId":started["flowId"],
                "callbackUrl":"good-code"
            }),
        )
        .await
        .unwrap();
    let done = next_in(&mut states, "succeeded").await;
    assert_eq!(done["message"], "Sign-in complete.");
    assert_eq!(
        waiting["interaction"]["url"],
        "https://claude.ai/oauth/authorize?code=true&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback"
    );
    assert_eq!(
        fixture.calls(),
        "auth login --claudeai\nauth status --json\n"
    );

    let signed_out = fixture
        .call(
            "owner",
            "provider.auth.logout",
            json!({"instanceId":"claudeAgent"}),
        )
        .await
        .unwrap();
    assert_eq!(signed_out["message"], "Signed out of Claude Code.");
}

#[tokio::test]
async fn claude_signs_in_with_a_pasted_code_and_signs_out() {
    let fixture = Fixture::new().await;
    let mut states = fixture.subscribe("owner", "claudeAgent");
    let idle = next_in(&mut states, "idle").await;
    assert_wire_state(&idle);
    assert_eq!(idle["methods"], claude::methods());

    let started = fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"claudeAgent"}),
        )
        .await
        .unwrap();
    assert_eq!(started["phase"], "starting");
    let flow_id = started["flowId"].as_str().unwrap().to_owned();
    let waiting = next_in(&mut states, "waiting").await;
    assert_wire_state(&waiting);
    assert_eq!(
        waiting["interaction"],
        json!({"type":"browser","id":flow_id,
               "url":"https://claude.ai/oauth/authorize?code=true&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback",
               "requiresConsent":false,"callbackKind":"code","acceptsCallback":true})
    );
    assert_eq!(waiting["authorizationUrl"], waiting["interaction"]["url"]);
    // The CLI never opens a browser on this machine.
    assert!(std::fs::read_to_string(fixture.fake.join("browser"))
        .unwrap()
        .ends_with("/browser"));

    let complete =
        |code: &str| json!({"instanceId":"claudeAgent","flowId":flow_id,"callbackUrl":code});
    let refused = fixture
        .call("owner", "provider.auth.complete", complete("two words"))
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        json!({"_tag":"ProviderSetupError","instanceId":"claudeAgent","operation":"complete",
               "detail":"Paste the code that claude.ai shows, then try again."})
    );
    assert_eq!(
        fixture
            .call("intruder", "provider.auth.complete", complete("good-code"))
            .await
            .unwrap_err()["detail"],
        "This sign-in is no longer active in this client."
    );
    let verifying = fixture
        .call("owner", "provider.auth.complete", complete(" good-code "))
        .await
        .unwrap();
    assert_eq!(verifying["phase"], "verifying");
    let done = next_in(&mut states, "succeeded").await;
    assert_wire_state(&done);
    assert_eq!(done["message"], "Sign-in complete.");
    assert_eq!(
        std::fs::read_to_string(fixture.fake.join("code")).unwrap(),
        "good-code"
    );
    assert_eq!(
        fixture.calls(),
        "auth login --claudeai\nauth status --json\n"
    );

    let signed_out = fixture
        .call(
            "owner",
            "provider.auth.logout",
            json!({"instanceId":"claudeAgent"}),
        )
        .await
        .unwrap();
    assert_wire_state(&signed_out);
    assert_eq!(signed_out["phase"], "idle");
    assert_eq!(signed_out["message"], "Signed out of Claude Code.");
    assert!(!fixture.fake.join("signed-in").exists());
}

#[tokio::test]
async fn claude_on_this_machine_uses_the_link_it_opened() {
    check_local_claude_link(false).await;
}

#[tokio::test]
async fn claude_waits_for_a_delayed_browser_link_before_accepting_a_pasted_code() {
    check_local_claude_link(true).await;
}

async fn check_local_claude_link(print_first: bool) {
    let fixture = Fixture::new().await;
    if print_first {
        std::fs::write(fixture.fake.join("print-first"), "").unwrap();
    }
    std::fs::write(fixture.fake.join("local"), "").unwrap();
    let mut states = fixture.subscribe("owner", "claudeAgent");
    let mut other = fixture.subscribe("other", "claudeAgent");
    fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"claudeAgent","methodId":"console","callbackMode":"server"}),
        )
        .await
        .unwrap();
    let waiting = next_in(&mut states, "waiting").await;
    assert_eq!(
        waiting["interaction"]["url"],
        "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54545%2Fcallback"
    );
    assert_eq!(waiting["interaction"]["acceptsCallback"], false);
    let hidden = next_in(&mut other, "waiting").await;
    assert_wire_state(&hidden);
    assert_eq!(hidden["interaction"], Value::Null);
    assert_eq!(hidden["authorizationUrl"], Value::Null);
    assert_eq!(
        hidden["message"],
        "Sign-in is in progress in another client."
    );
    assert_eq!(
        fixture
            .call(
                "owner",
                "provider.auth.complete",
                json!({"instanceId":"claudeAgent","flowId":waiting["flowId"],"callbackUrl":"code"}),
            )
            .await
            .unwrap_err()["detail"],
        "This sign-in does not accept a redirect URL."
    );
    std::fs::write(fixture.fake.join("callback"), "").unwrap();
    next_in(&mut states, "succeeded").await;
    assert!(fixture.calls().starts_with("auth login --console\n"));
}

#[tokio::test]
async fn cancelling_claude_stops_the_cli() {
    let fixture = Fixture::new().await;
    let mut states = fixture.subscribe("owner", "claudeAgent");
    let started = fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"claudeAgent"}),
        )
        .await
        .unwrap();
    next_in(&mut states, "waiting").await;
    let pid: i32 = std::fs::read_to_string(fixture.fake.join("claude-pid"))
        .unwrap()
        .parse()
        .unwrap();
    let helper =
        std::path::PathBuf::from(std::fs::read_to_string(fixture.fake.join("browser")).unwrap());
    assert!(helper.exists());
    let cancelled = fixture
        .call(
            "owner",
            "provider.auth.cancel",
            json!({"instanceId":"claudeAgent","flowId":started["flowId"]}),
        )
        .await
        .unwrap();
    assert_wire_state(&cancelled);
    assert_eq!(cancelled["phase"], "cancelled");
    assert_eq!(cancelled["message"], "Sign-in cancelled.");
    assert!(!fixture.fake.join("signed-in").exists());
    // SAFETY: signal 0 only checks that this process exists.
    assert_ne!(unsafe { libc::kill(pid, 0) }, 0, "Claude CLI still runs");
    assert!(
        !helper.parent().unwrap().exists(),
        "login directory still exists"
    );
    // A new flow can start straight away.
    let restarted = fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"claudeAgent"}),
        )
        .await
        .unwrap();
    next_in(&mut states, "waiting").await;
    fixture
        .call(
            "owner",
            "provider.auth.cancel",
            json!({"instanceId":"claudeAgent","flowId":restarted["flowId"]}),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn codex_signs_in_with_a_device_code() {
    let fixture = Fixture::new().await;
    let mut states = fixture.subscribe("owner", "codex");
    let idle = next_in(&mut states, "idle").await;
    assert_eq!(idle["methods"], codex::methods());
    assert_eq!(idle["methods"].as_array().unwrap().len(), 2);
    fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"codex"}),
        )
        .await
        .unwrap();
    let waiting = next_in(&mut states, "waiting").await;
    assert_wire_state(&waiting);
    assert_eq!(
        waiting["interaction"],
        json!({"type":"deviceCode","id":"deviceCode","url":"https://auth.openai.com/codex/device","userCode":"ABCD-1234"})
    );
    std::fs::write(fixture.fake.join("complete"), "ok").unwrap();
    let done = next_in(&mut states, "succeeded").await;
    assert_wire_state(&done);
    assert_eq!(done["methods"], idle["methods"]);
    let calls = fixture.calls();
    assert!(
        calls.contains("account/login/start {\"type\": \"chatgptDeviceCode\"}"),
        "{calls}"
    );
    assert!(
        calls.contains("account/read {\"refreshToken\": false}"),
        "{calls}"
    );

    let signed_out = fixture
        .call(
            "owner",
            "provider.auth.logout",
            json!({"instanceId":"codex"}),
        )
        .await
        .unwrap();
    assert_eq!(signed_out["message"], "Signed out of Codex.");
    assert!(
        fixture.calls().contains("account/logout \"<none>\""),
        "logout sends no parameters"
    );
    assert!(!fixture.fake.join("signed-in").exists());
}

#[tokio::test]
async fn cancelling_codex_cancels_the_login_and_stops_the_server() {
    let fixture = Fixture::new().await;
    let mut states = fixture.subscribe("owner", "codex");
    let started = fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"codex"}),
        )
        .await
        .unwrap();
    next_in(&mut states, "waiting").await;
    let pid: i32 = std::fs::read_to_string(fixture.fake.join("pid"))
        .unwrap()
        .parse()
        .unwrap();
    let cancelled = fixture
        .call(
            "owner",
            "provider.auth.cancel",
            json!({"instanceId":"codex","flowId":started["flowId"]}),
        )
        .await
        .unwrap();
    assert_eq!(cancelled["phase"], "cancelled");
    // The cancel answers once the login was cancelled and the server stopped.
    let calls = fixture.calls();
    assert!(
        calls.contains("account/login/cancel {\"loginId\": \"device-1\"}"),
        "{calls}"
    );
    // SAFETY: signal 0 only checks that the process exists.
    assert_ne!(
        unsafe { libc::kill(pid, 0) },
        0,
        "codex app-server still runs"
    );
}

#[tokio::test]
async fn codex_on_this_machine_opens_the_browser_link() {
    let fixture = Fixture::new().await;
    let mut states = fixture.subscribe("owner", "codex");
    fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"codex","callbackMode":"server"}),
        )
        .await
        .unwrap();
    let waiting = next_in(&mut states, "waiting").await;
    assert_eq!(
        waiting["interaction"],
        json!({"type":"browser","id":"browser","url":"https://auth.openai.com/oauth/authorize?client_id=x","requiresConsent":false,"acceptsCallback":false})
    );
    std::fs::write(fixture.fake.join("complete"), "access_denied").unwrap();
    assert_eq!(
        next_in(&mut states, "failed").await["message"],
        "Codex could not finish ChatGPT sign-in. Start again."
    );
}

#[tokio::test]
async fn codex_reports_a_refused_device_code() {
    let fixture = Fixture::new().await;
    std::fs::write(fixture.fake.join("refuse-device-code"), "").unwrap();
    let mut states = fixture.subscribe("owner", "codex");
    fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"codex"}),
        )
        .await
        .unwrap();
    assert!(next_in(&mut states, "failed").await["message"]
        .as_str()
        .unwrap()
        .starts_with("ChatGPT refused device code sign-in."));
}

#[tokio::test]
async fn codex_signs_in_with_an_api_key() {
    let fixture = Fixture::new().await;
    let mut states = fixture.subscribe("owner", "codex");
    let started = fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"codex","methodId":"apiKey"}),
        )
        .await
        .unwrap();
    let flow_id = started["flowId"].clone();
    let waiting = next_in(&mut states, "waiting").await;
    assert_wire_state(&waiting);
    assert_eq!(waiting["interaction"]["id"], "apiKey");
    let respond = |key: &str| {
        json!({"instanceId":"codex","flowId":flow_id,"interactionId":"apiKey",
               "response":{"type":"credentials","values":{"apiKey":key}}})
    };
    assert_eq!(
        fixture
            .call("owner", "provider.auth.respond", respond("  "))
            .await
            .unwrap_err()["detail"],
        "Enter an OpenAI API key."
    );
    fixture
        .call("owner", "provider.auth.respond", respond("sk-good"))
        .await
        .unwrap();
    next_in(&mut states, "succeeded").await;
}

#[tokio::test]
async fn codex_refuses_a_bad_api_key_without_echoing_it() {
    let fixture = Fixture::new().await;
    let mut states = fixture.subscribe("owner", "codex");
    let started = fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"codex","methodId":"apiKey"}),
        )
        .await
        .unwrap();
    next_in(&mut states, "waiting").await;
    fixture
        .call(
            "owner",
            "provider.auth.respond",
            json!({"instanceId":"codex","flowId":started["flowId"],"interactionId":"apiKey",
                   "response":{"type":"credentials","values":{"apiKey":"sk-bad"}}}),
        )
        .await
        .unwrap();
    let failed = next_in(&mut states, "failed").await;
    assert_eq!(failed["message"], "Codex did not accept the API key.");
    assert!(!failed.to_string().contains("sk-bad"));
}

#[tokio::test]
async fn a_missing_codex_reports_how_to_install_it() {
    let fixture = Fixture::new().await;
    std::fs::remove_file(fixture.fake.join("codex")).unwrap();
    let mut states = fixture.subscribe("owner", "codex");
    fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"codex"}),
        )
        .await
        .unwrap();
    assert_eq!(
        next_in(&mut states, "failed").await["message"],
        "Codex is not installed. Install Codex, then sign in."
    );
    assert_eq!(
        fixture
            .call(
                "owner",
                "provider.auth.logout",
                json!({"instanceId":"codex"})
            )
            .await
            .unwrap_err()["detail"],
        "Codex is not installed. Install Codex, then sign in."
    );
}

#[tokio::test]
async fn unsupported_operations_keep_the_references_errors() {
    let fixture = Fixture::new().await;
    assert_eq!(
        fixture
            .call(
                "owner",
                "provider.auth.removeMethod",
                json!({"instanceId":"codex","methodId":"apiKey"}),
            )
            .await
            .unwrap_err(),
        json!({"_tag":"ProviderSetupError","instanceId":"codex","operation":"removeMethod",
               "detail":"This provider does not support removing saved sign-in methods."})
    );
    assert_eq!(
        fixture
            .call(
                "owner",
                "provider.auth.respond",
                json!({"instanceId":"codex","flowId":"none","interactionId":"x","response":{"type":"browser","action":"accept"}}),
            )
            .await
            .unwrap_err()["operation"],
        "respond"
    );
    // Other drivers and unknown instances stay with `crate::rpc`.
    for instance in ["cursor", "missing"] {
        let params = json!({"instanceId": instance});
        assert!(rpc(
            &fixture.state,
            "owner",
            "provider.auth.start",
            &params,
            |_| async {}
        )
        .await
        .is_none());
    }
}

#[tokio::test]
async fn a_settings_change_rebuilds_the_controller_and_removal_ends_the_stream() {
    let fixture = Fixture::new().await;
    let mut states = fixture.subscribe("owner", "codex");
    next_in(&mut states, "idle").await;
    fixture
        .call(
            "owner",
            "provider.auth.start",
            json!({"instanceId":"codex"}),
        )
        .await
        .unwrap();
    next_in(&mut states, "waiting").await;
    let mut entry =
        fixture.state.settings.internal().unwrap()["providerInstances"]["codex"].clone();
    entry["config"]["launchArgs"] = json!("--verbose");
    fixture
        .state
        .settings
        .update(
            &json!({"patch":{"providerInstances":{"codex":entry,"claudeAgent":fixture.state.settings.internal().unwrap()["providerInstances"]["claudeAgent"]}}}),
            false,
        )
        .unwrap();
    // The rebuilt controller has no flow.
    let idle = next_in(&mut states, "idle").await;
    assert_eq!(idle["flowId"], Value::Null);
    let custom = json!({"driver":"codex","enabled":true,"config":{}});
    fixture
        .state
        .settings
        .update(
            &json!({"patch":{"providerInstances":{"codex_2":custom}}}),
            false,
        )
        .unwrap();
    let mut custom_states = fixture.subscribe("owner", "codex_2");
    next_in(&mut custom_states, "idle").await;
    fixture
        .state
        .settings
        .update(&json!({"patch":{"providerInstances":{}}}), false)
        .unwrap();
    let failure = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let next = custom_states.recv().await.unwrap();
            if next.get("failure").is_some() {
                return next["failure"]["error"].clone();
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        failure,
        json!({"_tag":"ProviderSetupError","instanceId":"codex_2","operation":"subscribe",
               "detail":"This provider instance is no longer available."})
    );
}

#[tokio::test]
async fn unsupported_profile_transfer_reports_a_setup_error_for_each_step() {
    let fixture = Fixture::new().await;
    for (method, operation) in [
        ("provider.chatgpt.reconnect-profile", "export"),
        ("provider.chatgpt.import-profile", "import"),
        ("provider.chatgpt.handoff.subscribe", "handoff"),
    ] {
        let Reply::Failure(failure) = crate::rpc::dispatch(
            &fixture.state,
            method,
            &json!({"instanceId":"codex","methodId":"chatgpt"}),
        )
        .await
        else {
            panic!("unexpected success for {method}");
        };
        assert_eq!(failure["error"]["_tag"], "ProviderSetupError");
        assert_eq!(failure["error"]["operation"], operation);
        assert_eq!(
            failure["error"]["detail"],
            "This provider does not support ChatGPT profile transfer."
        );
    }
}

fn browser_link(port: u16) -> String {
    format!("https://auth.openai.com/oauth/authorize?client_id=x&response_type=code&redirect_uri=http://127.0.0.1:{port}/auth/callback&state=abcdefghijklmnop&code_challenge_method=S256&code_challenge={}", "a".repeat(43))
}

#[tokio::test]
async fn codex_handoff_delivers_only_a_bound_callback_and_saves_a_reconnect_hint() {
    use axum::{response::Redirect, routing::get, Router};
    let fixture = Fixture::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let link = browser_link(listener.local_addr().unwrap().port());
    std::fs::write(fixture.fake.join("auth-url"), &link).unwrap();
    let profile = fixture
        .call(
            "owner",
            "provider.chatgpt.reconnect-profile",
            json!({"instanceId":"codex","methodId":"chatgpt","codexCallback":true}),
        )
        .await
        .unwrap();
    assert_eq!(profile["authorizationUrl"], link);
    let id = &profile["flowId"];
    let attempt = |query: &str| json!({"instanceId":"codex","profile":{"kind":"codexCallback","flowId":id,"query":query}});
    let import = "provider.chatgpt.import-profile";
    let valid = attempt("state=abcdefghijklmnop&code=synthetic");
    assert!(fixture.call("other", import, valid.clone()).await.is_err());
    assert!(fixture
        .call("owner", import, attempt("state=wrong&code=synthetic"))
        .await
        .is_err());
    let fake = fixture.fake.clone();
    let app = Router::new()
        .route("/auth/callback", get(|| async { Redirect::to("/success") }))
        .route(
            "/success",
            get(move || async move {
                std::fs::write(fake.join("complete"), "ok").unwrap();
                "ok"
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let done = tokio::time::timeout(
        Duration::from_secs(15),
        fixture.call("owner", import, valid.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(done["phase"], "succeeded");
    assert!(!done.to_string().contains("synthetic"));
    assert!(fixture.call("owner", import, valid).await.is_err());
    server.abort();
    let saved = &done["methods"][3];
    assert_eq!(saved["accountEmail"], "a@example.com");
    let reconnect = fixture
        .call(
            "owner",
            "provider.chatgpt.reconnect-profile",
            json!({"instanceId":"codex","methodId":saved["id"],"codexCallback":true}),
        )
        .await
        .unwrap();
    assert!(reconnect["authorizationUrl"]
        .as_str()
        .unwrap()
        .contains("login_hint=a%40example.com"));
    fixture
        .call(
            "owner",
            "provider.auth.cancel",
            json!({"instanceId":"codex","flowId":reconnect["flowId"]}),
        )
        .await
        .unwrap();
    let removed = fixture
        .call(
            "owner",
            "provider.auth.removeMethod",
            json!({"instanceId":"codex","methodId":saved["id"]}),
        )
        .await
        .unwrap();
    assert_eq!(removed["methods"], codex::methods());
}

#[tokio::test]
async fn primary_handoff_validates_state_filters_query_and_requires_no_local_instance() {
    let fixture = Fixture::new().await;
    let port = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let params = json!({"instanceId":"remote-only","environmentId":"remote","attemptId":"attempt","returnUrl":"https://example.org","profile":{"kind":"codexCallback","flowId":"flow","authorizationUrl":browser_link(port)}});
    let (tx, mut rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        rpc(
            &fixture.state,
            "local",
            "provider.chatgpt.handoff.subscribe",
            &params,
            |v| {
                let _ = tx.send(v);
                async {}
            },
        )
        .await
    });
    let first = rx.recv().await.unwrap();
    assert_wire_state(&first[0]["state"]);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for query in [
        "state=bad&code=x",
        "state=abcdefghijklmnop&code=x&code=y",
        "state=abcdefghijklmnop&code=x&error=denied",
        "state=abcdefghijklmnop&code=x&extra=no",
    ] {
        let response = client
            .get(format!("http://127.0.0.1:{port}/auth/callback?{query}"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().is_success(), query.ends_with("extra=no"));
    }
    assert_eq!(
        rx.recv().await.unwrap()[0],
        json!({"phase":"finished","profile":{"kind":"codexCallback","flowId":"flow","query":"state=abcdefghijklmnop&code=x"}})
    );
    assert!(matches!(server.await.unwrap(), Some(Reply::Success(_))));
}

//! Antigravity personal Google sign-in, as the reference's `makeAntigravityAuth`,
//! `parseAntigravityAuthorizationUrl` and `antigravityLoginResponse`
//! (`apps/server/src/provider/AntigravityAuth.ts` and
//! `antigravityAuthSupport.ts`): only the remote-friendly `agy acp --login`
//! code sign-in runs here. The runtime module resolves the executable and
//! profile, verifies the stored sign-in and signs out.
use super::flow::{Authenticator, Callback, Context, Controller, SetupError};
use super::OnChanged;
use crate::provider_status::antigravity_text::TurnLaunch;
use crate::AppState;
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
use url::Url;

/// `maxAuthorizationUrlLength`.
const MAX_URL_LENGTH: usize = 16_384;
/// The line bound while reading `agy` output: one authorization URL plus slack.
const MAX_OUTPUT_LINE: usize = 64 * 1024;
/// `ANTIGRAVITY_CODE_REDIRECT_URI`.
const CODE_REDIRECT_URI: &str = "https://antigravity.google/oauth-callback";
const AUTH_PREFIX: &str = "https://accounts.google.com/";

const INVALID_AUTHORIZATION_URL: &str = "Antigravity returned an invalid Google sign-in URL.";
const INVALID_LOGIN_RESPONSE: &str =
    "Paste the code from the Antigravity page, or that page's full URL.";
const ALREADY_SENT: &str = "The sign-in response was already sent. Wait for Google to finish.";
const INVALID_LINK: &str = "Antigravity returned an invalid Google sign-in link.";
const START_FAILED: &str = "Could not start Antigravity sign-in.";
const PREPARE_FAILED: &str = "Could not prepare Antigravity sign-in.";
const WORKSPACE_FAILED: &str = "Could not create an Antigravity setup workspace.";
const STOPPED: &str = "Antigravity sign-in stopped unexpectedly.";
const FINISH_FAILED: &str = "Antigravity could not finish Google sign-in. Start sign-in again.";
const NO_LINK: &str = "Antigravity did not show a Google sign-in link. Start sign-in again.";
const MORE_THAN_ONE: &str = "Antigravity started more than one Google sign-in request.";
const VERIFY_FAILED: &str = "Antigravity did not confirm the Google sign-in. Start sign-in again.";
const LOGOUT_FAILED: &str = "Antigravity sign-out failed. Try again.";

const STARTING_MESSAGE: &str = "Starting Google sign-in.";
const CHECKING_CREDENTIALS_MESSAGE: &str = "Checking credentials.";
const SUCCESS_MESSAGE: &str = "Signed in with Google.";
const CONNECTED_MESSAGE: &str = "Connected to Antigravity.";
const CANCELLED_MESSAGE: &str = "Google sign-in was cancelled.";
const EXPIRED_MESSAGE: &str = "Google sign-in expired. Start sign-in again.";
const LOGOUT_FAILED_MESSAGE: &str = "Antigravity sign-out failed. Try again.";
const WAITING_MESSAGE: &str =
    "Open the Google sign-in link, then paste the code from the Antigravity page here.";
const WAITING_GOOGLE_MESSAGE: &str = "Waiting for Google to finish sign-in.";
const CHECKING_MESSAGE: &str = "Checking Antigravity access and models.";

/// `authMethods` for the personal Google sign-in.
pub(crate) fn methods() -> Value {
    json!([
        {"id":"oauth-personal","name":"Log in with Google","description":null,"type":"agent"}
    ])
}

/// A validated Google sign-in link waiting for its response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AuthorizationUrl {
    pub(crate) authorization_url: String,
    pub(crate) redirect_uri: String,
    pub(crate) state: String,
}

fn utf16_len(value: &str) -> usize {
    value.encode_utf16().count()
}

fn has_whitespace(value: &str) -> bool {
    value.chars().any(char::is_whitespace)
}

fn single_query_value(url: &Url, key: &str) -> Option<String> {
    let mut values = url
        .query_pairs()
        .filter(|(name, _)| name.as_ref() == key)
        .map(|(_, value)| value.into_owned());
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

/// `parseAntigravityAuthorizationUrl(url, "code")`: only Google's exact CLI
/// authorization endpoint, with one non-empty state and Antigravity's exact
/// code redirect URL.
///
/// The error is a fixed failure, never the rejected URL or its state.
pub(crate) fn parse_authorization_url(
    authorization_url: &str,
) -> Result<AuthorizationUrl, SetupError> {
    let invalid = || SetupError::new("start", INVALID_AUTHORIZATION_URL);
    if utf16_len(authorization_url) > MAX_URL_LENGTH || has_whitespace(authorization_url) {
        return Err(invalid());
    }
    let url = Url::parse(authorization_url).map_err(|_| invalid())?;
    let state = single_query_value(&url, "state");
    let redirect_uri = single_query_value(&url, "redirect_uri");
    let response_type = single_query_value(&url, "response_type");
    let Some(state) = state else {
        return Err(invalid());
    };
    let Some(redirect_uri) = redirect_uri else {
        return Err(invalid());
    };
    if url.origin().ascii_serialization() != "https://accounts.google.com"
        || url.path() != "/o/oauth2/auth"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || response_type.as_deref() != Some("code")
        || state.is_empty()
        || utf16_len(&state) > 512
        || has_whitespace(&state)
        || redirect_uri != CODE_REDIRECT_URI
    {
        return Err(invalid());
    }
    Ok(AuthorizationUrl {
        authorization_url: authorization_url.to_owned(),
        redirect_uri,
        state,
    })
}

fn is_login_code(value: &str) -> bool {
    !value.is_empty()
        && utf16_len(value) <= 2_048
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'/' | b'~' | b'-')
        })
}

/// `antigravityLoginResponse` with a strict full-page check: either the code
/// `agy acp --login` reads from Antigravity's page, or that page's full URL
/// when it answers this sign-in with one state and one code, no error, no
/// fragment and no repeated query field.
///
/// The error is a fixed `respond` failure, never the rejected response.
pub(crate) fn validate_login_response(
    pending: &AuthorizationUrl,
    response: &str,
) -> Result<String, SetupError> {
    let invalid = || SetupError::new("respond", INVALID_LOGIN_RESPONSE);
    let value = response.trim();
    if is_login_code(value) {
        return Ok(value.to_owned());
    }
    if utf16_len(value) > MAX_URL_LENGTH || has_whitespace(value) {
        return Err(invalid());
    }
    let url = Url::parse(value).map_err(|_| invalid())?;
    let page = format!("{}{}", url.origin().ascii_serialization(), url.path());
    if page != pending.redirect_uri
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    let mut seen = HashSet::new();
    let mut states = Vec::new();
    let mut codes = Vec::new();
    for (key, value) in url.query_pairs() {
        if key == "error" || !seen.insert(key.clone()) {
            return Err(invalid());
        }
        if key == "state" {
            states.push(value.into_owned());
        } else if key == "code" {
            codes.push(value.into_owned());
        }
    }
    if states.len() != 1 || states[0] != pending.state || codes.len() != 1 || codes[0].is_empty() {
        return Err(invalid());
    }
    Ok(value.to_owned())
}

type LaunchFuture = BoxFuture<'static, Result<TurnLaunch, String>>;
type PersonalFuture = BoxFuture<'static, Result<(), String>>;
type LaunchFn = Arc<dyn Fn(&Arc<AppState>, &str) -> LaunchFuture + Send + Sync>;
type PersonalCall = Arc<dyn Fn(&Arc<AppState>, &str) -> PersonalFuture + Send + Sync>;

/// The personal Google sign-in of one instance. The runtime calls go through
/// a [`Weak`] so the server can drop while an authenticator is still cached.
#[derive(Clone)]
pub(crate) struct AntigravityAuth {
    state: Weak<AppState>,
    instance_id: String,
    on_changed: OnChanged,
    launch: LaunchFn,
    verify: PersonalCall,
    logout_personal: PersonalCall,
}

impl AntigravityAuth {
    fn new(state: &Arc<AppState>, instance_id: &str, on_changed: OnChanged) -> Self {
        let launch: LaunchFn = Arc::new(|state, id| {
            let state = Arc::clone(state);
            let id = id.to_owned();
            Box::pin(
                async move { crate::provider_status::antigravity_auth::launch(&state, &id).await },
            )
        });
        let verify: PersonalCall = Arc::new(|state, id| {
            let state = Arc::clone(state);
            let id = id.to_owned();
            Box::pin(
                async move { crate::provider_status::antigravity_auth::verify(&state, &id).await },
            )
        });
        let logout_personal: PersonalCall = Arc::new(|state, id| {
            let state = Arc::clone(state);
            let id = id.to_owned();
            Box::pin(
                async move { crate::provider_status::antigravity_auth::logout(&state, &id).await },
            )
        });
        Self {
            state: Arc::downgrade(state),
            instance_id: instance_id.to_owned(),
            on_changed,
            launch,
            verify,
            logout_personal,
        }
    }

    fn state(&self, operation: &'static str) -> Result<Arc<AppState>, SetupError> {
        self.state.upgrade().ok_or_else(|| {
            SetupError::new(operation, "This provider instance is no longer available.")
        })
    }
}

fn worker_detail(detail: String, fallback: &str) -> String {
    let detail = detail.trim();
    if detail.is_empty() {
        fallback.to_owned()
    } else {
        detail.to_owned()
    }
}

fn configured_auth(
    state: &Arc<AppState>,
    instance_id: &str,
    operation: &'static str,
) -> Result<crate::provider_status::AntigravityAuth, SetupError> {
    let settings = state
        .settings
        .internal()
        .map_err(|_| SetupError::new(operation, "Could not read the Antigravity settings."))?;
    let config = settings["providerInstances"][instance_id]["config"].clone();
    Ok(crate::provider_status::AntigravityAuth::of(&config))
}

async fn read_bounded_line<R>(reader: &mut R, max: usize) -> std::io::Result<Option<String>>
where
    R: tokio::io::AsyncBufRead + Unpin,
{
    let mut bytes = Vec::new();
    let mut oversized = false;
    let mut read_any = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if !read_any && !oversized {
                return Ok(None);
            }
            break;
        }
        read_any = true;
        let newline = available.iter().position(|byte| *byte == b'\n');
        let count = newline.unwrap_or(available.len());
        if !oversized {
            if bytes.len().saturating_add(count) > max {
                oversized = true;
                bytes.clear();
            } else {
                bytes.extend_from_slice(&available[..count]);
            }
        }
        reader.consume(count + usize::from(newline.is_some()));
        if newline.is_some() {
            break;
        }
    }
    if oversized {
        return Ok(Some(String::new()));
    }
    while bytes.last() == Some(&b'\r') {
        bytes.pop();
    }
    Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
}

fn check_extra_link(url: &str, pending: &AuthorizationUrl) -> Result<(), SetupError> {
    let parsed =
        parse_authorization_url(url).map_err(|_| SetupError::new("start", INVALID_LINK))?;
    if parsed.authorization_url != pending.authorization_url {
        return Err(SetupError::new("start", MORE_THAN_ONE));
    }
    Ok(())
}

fn exit_error(result: std::io::Result<std::process::ExitStatus>, before_link: bool) -> SetupError {
    match result {
        Err(_) => SetupError::new("start", STOPPED),
        Ok(status) if status.code() != Some(0) => SetupError::new("start", FINISH_FAILED),
        Ok(_) if before_link => SetupError::new("start", NO_LINK),
        Ok(_) => SetupError::new("start", STOPPED),
    }
}

struct ProcessGuard {
    tree: crate::process_tree::ChildTree,
    wait: tokio::task::JoinHandle<()>,
    stdout: tokio::task::JoinHandle<()>,
    armed: bool,
}

impl ProcessGuard {
    fn disarm(&mut self) {
        self.armed = false;
        self.tree.disarm();
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        if self.armed {
            self.tree.terminate();
            self.stdout.abort();
            // Let the wait task reap the terminated child.
        } else {
            self.wait.abort();
            self.stdout.abort();
        }
    }
}

impl AntigravityAuth {
    /// `agy acp --login`: print the Google link, read the code from stdin and
    /// exit once Antigravity stored the sign-in. Without a display it prints
    /// the link instead of opening a browser.
    async fn login_process(
        &self,
        launch: &TurnLaunch,
        context: &Context,
    ) -> Result<(), SetupError> {
        let directory = tempfile::Builder::new()
            .prefix("t3-antigravity-login-")
            .tempdir()
            .map_err(|_| SetupError::new("start", WORKSPACE_FAILED))?;
        let mut env = launch.env.clone();
        env.retain(|key, _| {
            !key.eq_ignore_ascii_case("DISPLAY") && !key.eq_ignore_ascii_case("WAYLAND_DISPLAY")
        });
        let mut command = tokio::process::Command::new(&launch.program);
        command
            .args(&launch.args)
            .arg("--login")
            .env_clear()
            .envs(&env)
            .current_dir(directory.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        command.process_group(0);
        let mut child = command
            .spawn()
            .map_err(|_| SetupError::new("start", START_FAILED))?;
        #[cfg(windows)]
        let tree = crate::process_tree::ChildTree::attach_handle(child.raw_handle());
        #[cfg(not(windows))]
        let tree = crate::process_tree::ChildTree::attach_pid(child.id());
        let mut stdin = child.stdin.take();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let (exit_tx, mut exit_rx) =
            tokio::sync::mpsc::channel::<std::io::Result<std::process::ExitStatus>>(1);
        let wait = tokio::spawn(async move {
            let result = child.wait().await;
            let _ = exit_tx.send(result).await;
        });
        if let Some(stderr) = stderr {
            tokio::spawn(async move {
                let mut stderr = stderr;
                let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
            });
        }
        let (line_tx, mut lines) = tokio::sync::mpsc::channel::<String>(4);
        let stdout = tokio::spawn(async move {
            let Some(stdout) = stdout else {
                return;
            };
            let mut reader = tokio::io::BufReader::new(stdout);
            while let Ok(Some(line)) = read_bounded_line(&mut reader, MAX_OUTPUT_LINE).await {
                let line = line.trim();
                if line.starts_with(AUTH_PREFIX) && line_tx.send(line.to_owned()).await.is_err() {
                    break;
                }
            }
        });
        let mut guard = ProcessGuard {
            tree,
            wait,
            stdout,
            armed: true,
        };

        let mut stdout_done = false;
        let pending = loop {
            tokio::select! {
                line = lines.recv(), if !stdout_done => match line {
                    Some(url) => {
                        let parsed = parse_authorization_url(&url)
                            .map_err(|_| SetupError::new("start", INVALID_LINK))?;
                        break parsed;
                    }
                    None => stdout_done = true,
                },
                status = exit_rx.recv() => match status {
                    Some(result) => {
                        guard.disarm();
                        return Err(exit_error(result, true));
                    }
                    None => return Err(SetupError::new("start", STOPPED)),
                },
            }
        };

        let (submit_tx, mut submit_rx) = tokio::sync::mpsc::channel::<String>(1);
        let submitted = Arc::new(AtomicBool::new(false));
        let pending_for_response = pending.clone();
        let response_context = context.clone();
        let respond: Callback = Arc::new(move |response: Value| {
            let submit_tx = submit_tx.clone();
            let submitted = submitted.clone();
            let pending = pending_for_response.clone();
            let context = response_context.clone();
            Box::pin(async move {
                if submitted.load(Ordering::SeqCst) {
                    return Err(SetupError::new("respond", ALREADY_SENT));
                }
                let value = if response["type"] == "credentials" {
                    response["values"]["code"].as_str().unwrap_or_default()
                } else {
                    ""
                };
                let response = validate_login_response(&pending, value)?;
                if submitted.swap(true, Ordering::SeqCst) {
                    return Err(SetupError::new("respond", ALREADY_SENT));
                }
                if submit_tx.try_send(response).is_err() {
                    submitted.store(false, Ordering::SeqCst);
                    return Err(SetupError::new("respond", STOPPED));
                }
                context.verifying_with_message(WAITING_GOOGLE_MESSAGE);
                Ok(())
            })
        });
        context.set_interaction_with_url(
            json!({
                "type":"credentials","id":context.flow_id,
                "fields":[{"name":"code","label":"Code from the Antigravity page","secret":false}]
            }),
            json!(pending.authorization_url),
            WAITING_MESSAGE,
            Some(respond),
            None,
        );

        let code = loop {
            tokio::select! {
                line = lines.recv(), if !stdout_done => match line {
                    Some(url) => check_extra_link(&url, &pending)?,
                    None => stdout_done = true,
                },
                accepted = submit_rx.recv() => match accepted {
                    Some(code) => break code,
                    None => return Err(SetupError::new("start", STOPPED)),
                },
                status = exit_rx.recv() => match status {
                    Some(result) => {
                        guard.disarm();
                        return Err(exit_error(result, false));
                    }
                    None => return Err(SetupError::new("start", STOPPED)),
                },
            }
        };
        if let Some(mut pipe) = stdin.take() {
            let _ = pipe.write_all(format!("{code}\n").as_bytes()).await;
            let _ = pipe.shutdown().await;
        }
        let status = loop {
            tokio::select! {
                line = lines.recv(), if !stdout_done => match line {
                    Some(url) => check_extra_link(&url, &pending)?,
                    None => stdout_done = true,
                },
                status = exit_rx.recv() => break status,
            }
        };
        while let Ok(url) = lines.try_recv() {
            check_extra_link(&url, &pending)?;
        }
        match status {
            Some(result) => {
                guard.disarm();
                let status = result.map_err(|_| SetupError::new("start", STOPPED))?;
                if status.code() != Some(0) {
                    return Err(SetupError::new("start", FINISH_FAILED));
                }
            }
            None => return Err(SetupError::new("start", STOPPED)),
        }
        drop(directory);
        Ok(())
    }

    async fn sign_in(&self, method_id: String, context: Context) -> Result<(), SetupError> {
        if method_id != "oauth-personal" {
            return Err(SetupError::new(
                "start",
                "The provider did not advertise this sign-in method.",
            ));
        }
        let state = self.state("start")?;
        let auth = configured_auth(&state, &self.instance_id, "start")?;
        if auth.uses_credentials() {
            context.verifying_with_message(CHECKING_MESSAGE);
            (self.verify)(&state, &self.instance_id)
                .await
                .map_err(|detail| {
                    SetupError::new("verify", worker_detail(detail, VERIFY_FAILED))
                })?;
            (self.on_changed)().await;
            return Ok(());
        }
        if auth.method != "oauth-personal" {
            crate::provider_status::antigravity_auth::browser_sign_in(
                &state,
                &self.instance_id,
                &context,
            )
            .await?;
            (self.on_changed)().await;
            return Ok(());
        }
        let launch = (self.launch)(&state, &self.instance_id)
            .await
            .map_err(|detail| SetupError::new("start", worker_detail(detail, PREPARE_FAILED)))?;
        self.login_process(&launch, &context).await?;
        context.verifying_with_message(CHECKING_MESSAGE);
        {
            let state = self.state("verify")?;
            (self.verify)(&state, &self.instance_id)
                .await
                .map_err(|detail| {
                    SetupError::new("verify", worker_detail(detail, VERIFY_FAILED))
                })?;
        }
        (self.on_changed)().await;
        Ok(())
    }
}

impl Authenticator for AntigravityAuth {
    fn authenticate(
        &self,
        method_id: String,
        context: Context,
    ) -> BoxFuture<'static, Result<(), SetupError>> {
        let this = self.clone();
        Box::pin(async move { this.sign_in(method_id, context).await })
    }

    fn logout(&self) -> BoxFuture<'static, Result<String, SetupError>> {
        let this = self.clone();
        Box::pin(async move {
            {
                let state = this.state("logout")?;
                configured_auth(&state, &this.instance_id, "logout")?;
                (this.logout_personal)(&state, &this.instance_id)
                    .await
                    .map_err(|detail| {
                        SetupError::new("logout", worker_detail(detail, LOGOUT_FAILED))
                    })?;
            }
            (this.on_changed)().await;
            Ok("Signed out of Google.".to_owned())
        })
    }
}

/// The instance's personal Google sign-in controller.
pub(crate) fn controller(
    instance_id: &str,
    state: &Arc<AppState>,
    on_changed: OnChanged,
) -> Controller {
    let method = state
        .settings
        .internal()
        .ok()
        .and_then(|settings| {
            settings["providerInstances"][instance_id]["config"]["authMethod"]
                .as_str()
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "oauth-personal".to_owned());
    let uses_browser = !matches!(method.as_str(), "gemini-api-key" | "agent-platform");
    let authenticator = AntigravityAuth::new(state, instance_id, on_changed);
    Controller::new(
        instance_id,
        methods(),
        Some("oauth-personal"),
        Arc::new(authenticator),
    )
    .with_messages(
        if uses_browser {
            STARTING_MESSAGE
        } else {
            CHECKING_CREDENTIALS_MESSAGE
        },
        if uses_browser {
            SUCCESS_MESSAGE
        } else {
            CONNECTED_MESSAGE
        },
        CANCELLED_MESSAGE,
        EXPIRED_MESSAGE,
        LOGOUT_FAILED_MESSAGE,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOGIN_URL: &str = "https://accounts.google.com/o/oauth2/auth?access_type=offline\
         &code_challenge_method=S256\
         &redirect_uri=https%3A%2F%2Fantigravity.google%2Foauth-callback\
         &response_type=code&state=login-state";
    const PAGE: &str = "https://antigravity.google/oauth-callback?state=login-state&code=4%2F0Ab-c";

    fn pending() -> AuthorizationUrl {
        parse_authorization_url(LOGIN_URL).unwrap()
    }

    fn assert_error(error: &SetupError, operation: &str, detail: &str, secrets: &[&str]) {
        assert_eq!(error.operation, operation);
        assert_eq!(error.detail, detail);
        for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
            assert!(!error.detail.contains(secret), "leaked {secret}");
        }
    }

    #[test]
    fn parses_only_the_cli_code_authorization_url() {
        let parsed = pending();
        assert_eq!(parsed.authorization_url, LOGIN_URL);
        assert_eq!(parsed.redirect_uri, CODE_REDIRECT_URI);
        assert_eq!(parsed.state, "login-state");

        let invalid_urls = [
            LOGIN_URL.replace("https:", "http:"),
            LOGIN_URL.replace("accounts.google.com", "accounts.google.com.example.invalid"),
            LOGIN_URL.replace("accounts.google.com", "secret@accounts.google.com"),
            LOGIN_URL.replace("/o/oauth2/auth", "/o/oauth2/v2/auth"),
            LOGIN_URL.replace("antigravity.google", "antigravity.google.example.invalid"),
            format!("{LOGIN_URL}#secret-fragment"),
            format!("{LOGIN_URL}&state=another-state"),
            LOGIN_URL.replace("login-state", ""),
            LOGIN_URL.replace("login-state", "opaque%0astate"),
            LOGIN_URL.replace("response_type=code", "response_type=token"),
            "not a URL containing secret-code".to_owned(),
        ];
        for invalid in invalid_urls {
            let error = parse_authorization_url(&invalid).unwrap_err();
            assert_error(
                &error,
                "start",
                INVALID_AUTHORIZATION_URL,
                &["login-state", "secret-code", "secret@", &invalid],
            );
        }
    }

    #[test]
    fn login_response_accepts_only_a_code_or_strict_owning_page_url() {
        let pending = pending();
        assert_eq!(
            validate_login_response(&pending, " 4/0Ab-code_1.x~ ").unwrap(),
            "4/0Ab-code_1.x~"
        );
        assert_eq!(validate_login_response(&pending, PAGE).unwrap(), PAGE);

        let invalid_responses = [
            String::new(),
            "4/0Ab code".to_owned(),
            "4/0Ab\nsecond line".to_owned(),
            PAGE.replace("login-state", "other-state"),
            PAGE.replace("antigravity.google", "evil.example"),
            PAGE.replace("&code=4%2F0Ab-c", ""),
            format!("{PAGE}&code=again"),
            format!("{PAGE}&state=login-state"),
            format!("{PAGE}&extra=one&extra=two"),
            format!("{PAGE}&error=access_denied"),
            "https://antigravity.google/oauth-callback?state=login-state&code=4%2F0Ab-c&error=access_denied"
                .to_owned(),
            "https://antigravity.google/oauth-callback?state=login-state&error=access_denied"
                .to_owned(),
            format!("{PAGE}#fragment"),
            format!("{PAGE}#"),
            "http://127.0.0.1:51234/?state=login-state&code=secret-code".to_owned(),
        ];
        for invalid in invalid_responses {
            let error = validate_login_response(&pending, &invalid).unwrap_err();
            assert_error(
                &error,
                "respond",
                INVALID_LOGIN_RESPONSE,
                &["login-state", "4/0Ab", "secret-code", &invalid],
            );
        }
    }

    use std::path::{Path, PathBuf};
    use std::time::Duration;

    const FAKE_AGY: &str = r#"#!/bin/sh
state="$FAKE_STATE"
printf '%s\n' "$*" >> "$state/calls"
printf '%s' "${DISPLAY-unset}" > "$state/display"
printf '%s' "${WAYLAND_DISPLAY-unset}" > "$state/wayland"
case " $* " in
  *" --login "*)
    printf '%s\n' "$$" > "$state/pid"
    sleep 30 &
    child=$!
    printf '%s\n' "$child" > "$state/child_pid"
    trap 'kill "$child" 2>/dev/null' EXIT
    printf '%s\n' "$FAKE_LOGIN_URL"
    IFS= read -r response || exit 1
    printf '%s' "$response" > "$state/response"
    [ "$response" = "$FAKE_EXPECT" ] || exit 1
    touch "$state/signed-in"
    exit 0
    ;;
  *) exit 2 ;;
esac
"#;

    fn write_script(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, body).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    struct Fake {
        dir: tempfile::TempDir,
        state: Arc<AppState>,
        script: PathBuf,
    }

    impl Fake {
        fn file(&self, name: &str) -> PathBuf {
            self.dir.path().join(name)
        }

        async fn new(auth_method: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let state = AppState::new(&dir.path().join("home"), Vec::new())
                .await
                .unwrap();
            state
                .settings
                .update(
                    &json!({"patch":{"providerInstances":{"antigravity":{
                        "driver":"antigravity","enabled":true,
                        "config":{"authMethod":auth_method}
                    }}}}),
                    false,
                )
                .unwrap();
            let script = dir.path().join("agy");
            write_script(&script, FAKE_AGY);
            Self { dir, state, script }
        }
    }

    #[derive(Default)]
    struct Hooks {
        launched: Arc<std::sync::atomic::AtomicUsize>,
        verified: Arc<std::sync::atomic::AtomicUsize>,
        logged_out: Arc<std::sync::atomic::AtomicUsize>,
        changed: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Hooks {
        fn on_changed(&self) -> OnChanged {
            let changed = self.changed.clone();
            Arc::new(move || {
                let changed = changed.clone();
                Box::pin(async move {
                    changed.fetch_add(1, Ordering::SeqCst);
                })
            })
        }

        fn auth(
            &self,
            fake: &Fake,
            expected: &str,
            verify: Result<(), String>,
            logout: Result<(), String>,
        ) -> AntigravityAuth {
            let state_dir = fake.dir.path().to_path_buf();
            let script = fake.script.clone();
            let launched = self.launched.clone();
            let expected = expected.to_owned();
            let launch: LaunchFn = Arc::new(move |_state, _id| {
                launched.fetch_add(1, Ordering::SeqCst);
                let mut env = crate::provider_status::ProcessEnv::new();
                env.insert("PATH".into(), "/usr/bin:/bin".into());
                env.insert("FAKE_STATE".into(), state_dir.display().to_string());
                env.insert("FAKE_LOGIN_URL".into(), LOGIN_URL.into());
                env.insert("FAKE_EXPECT".into(), expected.clone());
                let launch = TurnLaunch {
                    program: script.display().to_string(),
                    args: vec![
                        "acp".into(),
                        "--gemini-dir".into(),
                        state_dir.join("profile").display().to_string(),
                        "--app-data-dir".into(),
                        "antigravity-acp".into(),
                    ],
                    env,
                    run_temp_parent: state_dir.join("run-tmp"),
                    version: Some("1.5.12".into()),
                    auth_method: "oauth-personal".into(),
                };
                Box::pin(async move { Ok(launch) })
            });
            let verified = self.verified.clone();
            let verify_result = verify.clone();
            let verify: PersonalCall = Arc::new(move |_state, _id| {
                verified.fetch_add(1, Ordering::SeqCst);
                let result = verify_result.clone();
                Box::pin(async move { result })
            });
            let logged_out = self.logged_out.clone();
            let logout_result = logout.clone();
            let logout_personal: PersonalCall = Arc::new(move |_state, _id| {
                logged_out.fetch_add(1, Ordering::SeqCst);
                let result = logout_result.clone();
                Box::pin(async move { result })
            });
            AntigravityAuth {
                state: Arc::downgrade(&fake.state),
                instance_id: "antigravity".into(),
                on_changed: self.on_changed(),
                launch,
                verify,
                logout_personal,
            }
        }
    }

    fn test_controller(
        fake: &Fake,
        hooks: &Hooks,
        timeout: Duration,
        verify: Result<(), String>,
    ) -> Controller {
        let auth = hooks.auth(fake, "4/0Ab-code", verify, Ok(()));
        Controller::with_timeout(
            "antigravity",
            methods(),
            Some("oauth-personal"),
            Arc::new(auth),
            timeout,
        )
        .with_messages(
            STARTING_MESSAGE,
            SUCCESS_MESSAGE,
            CANCELLED_MESSAGE,
            EXPIRED_MESSAGE,
            LOGOUT_FAILED_MESSAGE,
        )
    }

    async fn until(controller: &Controller, phase: &str) -> Value {
        let mut watch = controller.watch();
        if watch.current.state["phase"] == phase {
            return watch.current.state;
        }
        let wait = async {
            loop {
                let next = watch.changes.recv().await.unwrap();
                if next.state["phase"] == phase {
                    return next.state;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .unwrap_or_else(|_| panic!("no {phase} state"))
    }

    fn credential(code: &str) -> Value {
        json!({"type":"credentials","values":{"code":code}})
    }

    async fn wait_for_file(path: &Path) -> String {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(text) = tokio::fs::read_to_string(path).await {
                    if !text.is_empty() {
                        return text;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} was not written", path.display()))
    }

    async fn wait_dead(pid: i32) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                // SAFETY: kill(pid, 0) only checks whether the process exists.
                if unsafe { libc::kill(pid, 0) } != 0 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("process {pid} stayed alive"));
    }

    #[tokio::test]
    async fn personal_code_sign_in_keeps_the_link_private_and_verifies() {
        let fake = Fake::new("oauth-personal").await;
        let hooks = Hooks::default();
        let controller = test_controller(&fake, &hooks, Duration::from_secs(5), Ok(()));
        let started = controller.start("owner", None, None).await.unwrap();
        assert_eq!(started["phase"], "starting");
        assert_eq!(started["message"], STARTING_MESSAGE);
        let flow_id = started["flowId"].as_str().unwrap().to_owned();

        let waiting = until(&controller, "waiting").await;
        assert_eq!(waiting["authorizationUrl"], LOGIN_URL);
        assert_eq!(waiting["message"], WAITING_MESSAGE);
        assert_eq!(
            waiting["interaction"],
            json!({
                "type":"credentials","id":flow_id,
                "fields":[{"name":"code","label":"Code from the Antigravity page","secret":false}]
            })
        );
        let other = controller.view("other", &controller.watch().current);
        assert_eq!(other["phase"], "waiting");
        assert_eq!(other["flowId"], Value::Null);
        assert_eq!(other["authorizationUrl"], Value::Null);
        assert_eq!(other["interaction"], Value::Null);
        assert_eq!(other["expiresAt"], Value::Null);
        assert_eq!(
            other["message"],
            "Sign-in is in progress in another client."
        );

        assert_eq!(wait_for_file(&fake.file("display")).await, "unset");
        assert_eq!(wait_for_file(&fake.file("wayland")).await, "unset");
        let calls = wait_for_file(&fake.file("calls")).await;
        assert!(calls.contains("--login"), "{calls}");

        for invalid in [
            "http://127.0.0.1:51234/?state=login-state&code=secret-code",
            "two words",
            "",
        ] {
            let error = controller
                .respond("owner", &flow_id, &flow_id, credential(invalid))
                .await
                .unwrap_err();
            assert_eq!(error.operation, "respond");
            assert_eq!(error.detail, INVALID_LOGIN_RESPONSE);
            assert!(!error.detail.contains("secret-code"));
            assert_eq!(controller.watch().current.state["phase"], "waiting");
        }
        let intruder = controller
            .respond("other", &flow_id, &flow_id, credential("4/0Ab-code"))
            .await
            .unwrap_err();
        assert_eq!(
            intruder.detail,
            "This sign-in is no longer active in this client."
        );

        let verifying = controller
            .respond("owner", &flow_id, &flow_id, credential(" 4/0Ab-code "))
            .await
            .unwrap();
        assert_eq!(verifying["phase"], "verifying");
        assert_eq!(verifying["message"], WAITING_GOOGLE_MESSAGE);
        let done = until(&controller, "succeeded").await;
        assert_eq!(done["message"], SUCCESS_MESSAGE);
        assert_eq!(done["authorizationUrl"], Value::Null);
        assert_eq!(done["interaction"], Value::Null);
        assert_eq!(done["expiresAt"], Value::Null);
        assert!(!done.to_string().contains("4/0Ab-code"));
        assert_eq!(
            std::fs::read_to_string(fake.file("response")).unwrap(),
            "4/0Ab-code"
        );
        assert_eq!(hooks.launched.load(Ordering::SeqCst), 1);
        assert_eq!(hooks.verified.load(Ordering::SeqCst), 1);
        assert_eq!(hooks.changed.load(Ordering::SeqCst), 1);

        let signed_out = controller.logout().await.unwrap();
        assert_eq!(signed_out["phase"], "idle");
        assert_eq!(signed_out["message"], "Signed out of Google.");
        assert_eq!(hooks.logged_out.load(Ordering::SeqCst), 1);
        assert_eq!(hooks.changed.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cancelling_personal_sign_in_kills_the_login_process_tree() {
        let fake = Fake::new("oauth-personal").await;
        let hooks = Hooks::default();
        let controller = test_controller(&fake, &hooks, Duration::from_secs(5), Ok(()));
        let started = controller.start("owner", None, None).await.unwrap();
        let flow_id = started["flowId"].as_str().unwrap().to_owned();
        until(&controller, "waiting").await;
        let pid: i32 = wait_for_file(&fake.file("pid"))
            .await
            .trim()
            .parse()
            .unwrap();
        let child: i32 = wait_for_file(&fake.file("child_pid"))
            .await
            .trim()
            .parse()
            .unwrap();

        assert_eq!(
            controller
                .cancel("other", &flow_id)
                .await
                .unwrap_err()
                .detail,
            "This sign-in is no longer active in this client."
        );
        let cancelled = controller.cancel("owner", &flow_id).await.unwrap();
        assert_eq!(cancelled["phase"], "cancelled");
        assert_eq!(cancelled["message"], CANCELLED_MESSAGE);
        assert_eq!(cancelled["authorizationUrl"], Value::Null);
        assert_eq!(cancelled["interaction"], Value::Null);
        wait_dead(pid).await;
        wait_dead(child).await;
        assert!(!fake.file("signed-in").exists());
        assert!(!fake.file("response").exists());
        assert_eq!(hooks.verified.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn personal_sign_in_expires_and_kills_the_login_process() {
        let fake = Fake::new("oauth-personal").await;
        let hooks = Hooks::default();
        let controller = test_controller(&fake, &hooks, Duration::from_millis(250), Ok(()));
        let started = controller.start("owner", None, None).await.unwrap();
        let flow_id = started["flowId"].clone();
        let failed = until(&controller, "failed").await;
        assert_eq!(failed["message"], EXPIRED_MESSAGE);
        assert_eq!(failed["flowId"], flow_id);
        assert_eq!(failed["authorizationUrl"], Value::Null);
        assert_eq!(failed["interaction"], Value::Null);
        assert_eq!(failed["expiresAt"], Value::Null);
        assert_eq!(hooks.verified.load(Ordering::SeqCst), 0);
        if let Ok(pid) = std::fs::read_to_string(fake.file("pid")) {
            if let Ok(pid) = pid.trim().parse::<i32>() {
                wait_dead(pid).await;
            }
        }
    }

    #[tokio::test]
    async fn non_personal_credentials_verify_without_a_login_process() {
        let fake = Fake::new("gemini-api-key").await;
        let hooks = Hooks::default();
        let controller = test_controller(&fake, &hooks, Duration::from_secs(5), Ok(()));
        let started = controller.start("owner", None, None).await.unwrap();
        assert_eq!(started["phase"], "starting");
        let done = until(&controller, "succeeded").await;
        assert_eq!(done["message"], SUCCESS_MESSAGE);
        assert_eq!(hooks.launched.load(Ordering::SeqCst), 0);
        assert_eq!(hooks.verified.load(Ordering::SeqCst), 1);
        assert!(!fake.file("calls").exists());

        let signed_out = controller.logout().await.unwrap();
        assert_eq!(signed_out["phase"], "idle");
        assert_eq!(hooks.logged_out.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn unknown_sign_in_method_is_rejected_before_a_process_starts() {
        let fake = Fake::new("gemini-api-key").await;
        let hooks = Hooks::default();
        let controller = test_controller(&fake, &hooks, Duration::from_secs(5), Ok(()));
        controller
            .start("owner", Some("apiKey".into()), None)
            .await
            .unwrap();
        let failed = until(&controller, "failed").await;
        assert_eq!(
            failed["message"],
            "The provider did not advertise this sign-in method."
        );
        assert_eq!(hooks.launched.load(Ordering::SeqCst), 0);
        assert_eq!(hooks.verified.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn verification_failure_does_not_pretend_sign_in_succeeded() {
        let fake = Fake::new("oauth-personal").await;
        let hooks = Hooks::default();
        let controller = test_controller(
            &fake,
            &hooks,
            Duration::from_secs(5),
            Err("Antigravity did not confirm the Google sign-in.".into()),
        );
        let started = controller.start("owner", None, None).await.unwrap();
        let flow_id = started["flowId"].as_str().unwrap().to_owned();
        until(&controller, "waiting").await;
        controller
            .respond("owner", &flow_id, &flow_id, credential("4/0Ab-code"))
            .await
            .unwrap();
        let failed = until(&controller, "failed").await;
        assert_eq!(
            failed["message"],
            "Antigravity did not confirm the Google sign-in."
        );
        assert_eq!(failed["authorizationUrl"], Value::Null);
        assert_eq!(failed["interaction"], Value::Null);
        assert_eq!(hooks.verified.load(Ordering::SeqCst), 1);
        assert_eq!(hooks.changed.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn invalid_login_link_fails_closed_without_showing_a_state_or_link() {
        let fake = Fake::new("oauth-personal").await;
        write_script(
            &fake.script,
            "#!/bin/sh\nprintf '%s\\n' 'https://accounts.google.com/o/oauth2/v2/auth?state=secret-state'\nsleep 30\n",
        );
        let hooks = Hooks::default();
        let controller = test_controller(&fake, &hooks, Duration::from_secs(5), Ok(()));
        controller.start("owner", None, None).await.unwrap();
        let failed = until(&controller, "failed").await;
        assert_eq!(failed["message"], INVALID_LINK);
        assert_eq!(failed["authorizationUrl"], Value::Null);
        assert_eq!(failed["interaction"], Value::Null);
        assert!(!failed.to_string().contains("secret-state"));
        assert_eq!(hooks.verified.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn provider_auth_routes_antigravity_through_its_controller() {
        let fake = Fake::new("gemini-api-key").await;
        let (tx, mut states) = tokio::sync::mpsc::unbounded_channel();
        let state = fake.state.clone();
        tokio::spawn(async move {
            let params = json!({"instanceId":"antigravity"});
            let reply = crate::provider_auth::rpc(
                &state,
                "owner",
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
            if let Some(crate::rpc_protocol::Reply::Failure(error)) = reply {
                let _ = tx.send(json!({"failure":error}));
            }
        });
        let idle = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let next = states.recv().await.unwrap();
                if next["phase"] == "idle" {
                    return next;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(idle["instanceId"], "antigravity");
        assert_eq!(idle["credentialOwner"], "provider");
        assert_eq!(idle["methods"], methods());

        let started = tokio::time::timeout(
            Duration::from_secs(5),
            crate::provider_auth::rpc(
                &fake.state,
                "owner",
                "provider.auth.start",
                &json!({"instanceId":"antigravity"}),
                |_| async {},
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let started = match started {
            crate::rpc_protocol::Reply::Success(value) => value,
            other => panic!("unexpected reply: {other:?}"),
        };
        assert_eq!(started["phase"], "starting");
        let failed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let next = states.recv().await.unwrap();
                if next["phase"] == "failed" {
                    return next;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(
            failed["message"],
            "Antigravity could not authenticate with the configured credentials."
        );
        assert!(!fake.file("calls").exists());
    }

    const FAKE_NODE: &str = r#"#!/bin/sh
if [ "$1" = "-e" ]; then
  printf '__T3_ANTIGRAVITY_AUTH_URL__"%s"\n' "$4" >&2
  exit 0
fi
exit 0
"#;

    const FAKE_AGY_RUNTIME: &str = r#"#!/usr/bin/env python3
import json, os, sys
log = os.environ.get("FAKE_AGY_LOG")
def write_log(event):
    if log:
        with open(log, "a") as f:
            f.write(json.dumps(event) + "\n")
def send(message):
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()
args = sys.argv[1:]
write_log({"event": "start", "pid": os.getpid(), "args": args,
           "geminiHome": os.environ.get("GEMINI_HOME"),
           "tokenStorage": os.environ.get("AGY_CLI_FORCE_FILE_TOKEN_STORAGE")})
if os.environ.get("FAKE_UNIFIED_SESSION") == "1" and os.environ.get(
        "AGY_CLI_FORCE_FILE_TOKEN_STORAGE") != "1":
    sys.stderr.write("unified Google session is active; run 'agy login' to sign in again\\n")
    sys.exit(1)
if "--login" in args:
    sys.stdout.write("https://accounts.google.com/o/oauth2/auth?access_type=offline&code_challenge_method=S256&redirect_uri=https%3A%2F%2Fantigravity.google%2Foauth-callback&response_type=code&state=login-state\n")
    sys.stdout.flush()
    response = sys.stdin.readline().strip()
    write_log({"event": "login-response", "response": response})
    if response not in ("4/0Ab-code", "https://antigravity.google/oauth-callback?state=login-state&code=4%2F0Ab-c"):
        sys.exit(1)
    sys.exit(0)
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    message = json.loads(line)
    method = message.get("method")
    request_id = message.get("id")
    write_log({"event": "request", "method": method, "params": message.get("params")})
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": request_id, "result": {
            "protocolVersion": 2,
            "agentInfo": {"version": "1.5.12"},
            "agentCapabilities": {"auth": {"logout": {}}},
            "authMethods": [{"id": "oauth-personal", "name": "Log in with Google"}],
        }})
    elif method == "authenticate":
        send({"jsonrpc": "2.0", "id": request_id, "result": {}})
    elif method == "session/new":
        send({"jsonrpc": "2.0", "id": request_id, "result": {
            "sessionId": "11111111-1111-4111-8111-111111111111",
            "configOptions": [{
                "id": "model", "name": "Model", "category": "model",
                "type": "select", "currentValue": "gemini-test",
                "options": [
                    {"value": "gemini-test", "name": "Gemini Test"},
                    {"value": "gemini-pro", "name": "Gemini Pro"},
                ],
            }],
        }})
    elif method == "logout":
        send({"jsonrpc": "2.0", "id": request_id, "result": {}})
    else:
        send({"jsonrpc": "2.0", "id": request_id, "result": {}})
"#;

    async fn until_rpc_phase(
        states: &mut tokio::sync::mpsc::UnboundedReceiver<Value>,
        phase: &str,
    ) -> Value {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let next = states.recv().await.unwrap();
                if next["phase"] == phase {
                    return next;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no {phase} state"))
    }

    async fn subscribe_rpc(state: &Arc<AppState>) -> tokio::sync::mpsc::UnboundedReceiver<Value> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let state = state.clone();
        tokio::spawn(async move {
            let params = json!({"instanceId":"antigravity"});
            let reply = crate::provider_auth::rpc(
                &state,
                "owner",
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
            if let Some(crate::rpc_protocol::Reply::Failure(error)) = reply {
                let _ = tx.send(json!({"failure":error}));
            }
        });
        rx
    }

    async fn real_runtime_state(
        root: &Path,
        agy: &Path,
        config: Value,
        environment: Vec<Value>,
    ) -> Arc<AppState> {
        let state = AppState::new(root.join("state"), Vec::new()).await.unwrap();
        let mut config = config;
        config["binaryPath"] = json!(agy.display().to_string());
        state
            .settings
            .update(
                &json!({"patch":{"providerInstances":{"antigravity":{
                    "driver":"antigravity","enabled":true,
                    "config": config,
                    "environment": environment,
                }}}}),
                false,
            )
            .unwrap();
        state
    }

    #[tokio::test]
    async fn personal_google_sign_in_works_through_real_runtime_helpers() {
        let root = tempfile::tempdir().unwrap();
        let bin = root.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        write_script(&bin.join("node"), FAKE_NODE);
        let agy = root.path().join("agy");
        write_script(&agy, FAKE_AGY_RUNTIME);
        let log = root.path().join("agy.log");
        let state = AppState::new(root.path().join("state"), Vec::new())
            .await
            .unwrap();
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        state
            .settings
            .update(
                &json!({"patch":{"providerInstances":{"antigravity":{
                    "driver":"antigravity","enabled":true,
                    "config":{"binaryPath":agy.display().to_string(),"authMethod":"oauth-personal"},
                    "environment":[
                        {"name":"PATH","value":path,"sensitive":false},
                        {"name":"HOME","value":root.path().join("home").display().to_string(),"sensitive":false},
                        {"name":"FAKE_AGY_LOG","value":log.display().to_string(),"sensitive":false},
                        {"name":"FAKE_UNIFIED_SESSION","value":"1","sensitive":false},
                        {"name":"AGY_CLI_FORCE_FILE_TOKEN_STORAGE","value":"0","sensitive":false},
                        {"name":"GEMINI_HOME","value":"/shared-gemini-home","sensitive":false}
                    ]
                }}}}),
                false,
            )
            .unwrap();

        let (tx, mut states) = tokio::sync::mpsc::unbounded_channel();
        let subscribe_state = state.clone();
        tokio::spawn(async move {
            let params = json!({"instanceId":"antigravity"});
            let reply = crate::provider_auth::rpc(
                &subscribe_state,
                "owner",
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
            if let Some(crate::rpc_protocol::Reply::Failure(error)) = reply {
                let _ = tx.send(json!({"failure":error}));
            }
        });
        let idle = until_rpc_phase(&mut states, "idle").await;
        assert_eq!(idle["methods"], methods());

        let started = crate::provider_auth::rpc(
            &state,
            "owner",
            "provider.auth.start",
            &json!({"instanceId":"antigravity"}),
            |_| async {},
        )
        .await
        .unwrap();
        let flow_id = match &started {
            crate::rpc_protocol::Reply::Success(value) => {
                value["flowId"].as_str().unwrap().to_owned()
            }
            other => panic!("unexpected reply: {other:?}"),
        };
        let waiting = until_rpc_phase(&mut states, "waiting").await;
        assert_eq!(waiting["authorizationUrl"], LOGIN_URL);
        assert_eq!(waiting["interaction"]["type"], "credentials");

        let verifying = crate::provider_auth::rpc(
            &state,
            "owner",
            "provider.auth.respond",
            &json!({
                "instanceId":"antigravity","flowId":flow_id,"interactionId":flow_id,
                "response":{"type":"credentials","values":{"code":"4/0Ab-code"}}
            }),
            |_| async {},
        )
        .await
        .unwrap();
        assert!(matches!(
            verifying,
            crate::rpc_protocol::Reply::Success(ref value) if value["phase"] == "verifying"
        ));
        let succeeded = until_rpc_phase(&mut states, "succeeded").await;
        assert_eq!(succeeded["message"], SUCCESS_MESSAGE);
        let log_text = std::fs::read_to_string(&log).unwrap();
        assert!(log_text.contains("\"tokenStorage\": \"1\""), "{log_text}");
        assert!(log_text.contains("providers/antigravity/"), "{log_text}");
        assert!(!log_text.contains("/shared-gemini-home"), "{log_text}");
        let row = state.provider_status.latest_row("antigravity").unwrap();
        assert_eq!(row["auth"]["status"], "authenticated");
        assert_eq!(row["status"], "ready");
        assert!(row["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["slug"] == "gemini-test"));

        let signed_out = crate::provider_auth::rpc(
            &state,
            "owner",
            "provider.auth.logout",
            &json!({"instanceId":"antigravity"}),
            |_| async {},
        )
        .await
        .unwrap();
        assert!(matches!(
            signed_out,
            crate::rpc_protocol::Reply::Success(ref value)
                if value["phase"] == "idle" && value["message"] == "Signed out of Google."
        ));
        let row = state.provider_status.latest_row("antigravity").unwrap();
        assert_eq!(row["auth"]["status"], "unauthenticated");

        let entries: Vec<Value> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        assert!(entries
            .iter()
            .any(|entry| entry["event"] == "login-response"));
        assert!(entries
            .iter()
            .any(|entry| entry["event"] == "request" && entry["method"] == "session/new"));
        assert!(entries
            .iter()
            .any(|entry| entry["event"] == "request" && entry["method"] == "logout"));
    }

    const FAKE_AGY_BROWSER: &str = r#"#!/usr/bin/env python3
import json, os, sys
from http.server import BaseHTTPRequestHandler, HTTPServer
log = os.environ.get("FAKE_AGY_LOG")
def write_log(event):
    if log:
        with open(log, "a") as f:
            f.write(json.dumps(event) + "\n")
def send(message):
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()
args = sys.argv[1:]
write_log({"event": "start", "pid": os.getpid(), "args": args})
token_file = os.environ.get("FAKE_AGY_TOKEN_FILE")
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    message = json.loads(line)
    method = message.get("method")
    request_id = message.get("id")
    write_log({"event": "request", "method": method, "params": message.get("params")})
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": request_id, "result": {
            "protocolVersion": 2,
            "agentInfo": {"version": "1.5.22"},
            "agentCapabilities": {"auth": {"logout": {}}},
            "authMethods": [{"id": "oauth-personal", "name": "Log in with Google"}],
        }})
    elif method == "authenticate":
        if token_file and not os.path.exists(token_file):
            class Handler(BaseHTTPRequestHandler):
                def do_GET(self):
                    write_log({"event": "callback", "path": self.path})
                    self.send_response(200)
                    self.send_header("Content-Length", "2")
                    self.end_headers()
                    self.wfile.write(b"ok")
                def log_message(self, *a):
                    pass
            server = HTTPServer(("127.0.0.1", 0), Handler)
            port = server.server_address[1]
            url = f"https://accounts.google.com/o/oauth2/v2/auth?response_type=code&redirect_uri=http%3A%2F%2F127.0.0.1%3A{port}%2F&state=browser-state"
            sys.stdout.write("Open the following link to authenticate the ACP server: " + url + "\n")
            sys.stdout.flush()
            server.handle_request()
            server.server_close()
            with open(token_file, "w") as f:
                f.write("signed-in")
        send({"jsonrpc": "2.0", "id": request_id, "result": {}})
    elif method == "session/new":
        send({"jsonrpc": "2.0", "id": request_id, "result": {
            "sessionId": "11111111-1111-4111-8111-111111111111",
            "configOptions": [{
                "id": "model", "name": "Model", "category": "model",
                "type": "select", "currentValue": "gemini-test",
                "options": [
                    {"value": "gemini-test", "name": "Gemini Test"},
                    {"value": "gemini-pro", "name": "Gemini Pro"},
                ],
            }],
        }})
    elif method == "logout":
        send({"jsonrpc": "2.0", "id": request_id, "result": {}})
    else:
        send({"jsonrpc": "2.0", "id": request_id, "result": {}})
"#;

    #[tokio::test]
    async fn credential_sign_in_verifies_through_real_runtime_helpers() {
        let root = tempfile::tempdir().unwrap();
        let bin = root.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        write_script(&bin.join("node"), FAKE_NODE);
        let agy = root.path().join("agy");
        write_script(&agy, FAKE_AGY_RUNTIME);
        let log = root.path().join("agy.log");
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let environment = vec![
            json!({"name":"PATH","value":path,"sensitive":false}),
            json!({"name":"HOME","value":root.path().join("home").display().to_string(),"sensitive":false}),
            json!({"name":"FAKE_AGY_LOG","value":log.display().to_string(),"sensitive":false}),
        ];
        let state = real_runtime_state(
            root.path(),
            &agy,
            json!({"authMethod":"gemini-api-key","apiKey":"test-key"}),
            environment,
        )
        .await;
        let mut states = subscribe_rpc(&state).await;
        let _idle = until_rpc_phase(&mut states, "idle").await;
        let started = crate::provider_auth::rpc(
            &state,
            "owner",
            "provider.auth.start",
            &json!({"instanceId":"antigravity"}),
            |_| async {},
        )
        .await
        .unwrap();
        assert!(matches!(
            started,
            crate::rpc_protocol::Reply::Success(ref value)
                if value["phase"] == "starting" && value["message"] == CHECKING_CREDENTIALS_MESSAGE
        ));
        let succeeded = until_rpc_phase(&mut states, "succeeded").await;
        assert_eq!(succeeded["message"], CONNECTED_MESSAGE);
        let row = state.provider_status.latest_row("antigravity").unwrap();
        assert_eq!(row["auth"]["status"], "authenticated");
        assert_eq!(row["auth"]["type"], "gemini-api-key");
        assert_eq!(row["status"], "ready");
        assert!(row["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["slug"] == "gemini-test"));
    }

    #[tokio::test]
    async fn browser_sign_in_accepts_the_loopback_callback_and_verifies() {
        let root = tempfile::tempdir().unwrap();
        let bin = root.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        write_script(&bin.join("node"), FAKE_NODE);
        let agy = root.path().join("agy");
        write_script(&agy, FAKE_AGY_BROWSER);
        let log = root.path().join("agy.log");
        let token = root.path().join("token");
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let environment = vec![
            json!({"name":"PATH","value":path,"sensitive":false}),
            json!({"name":"HOME","value":root.path().join("home").display().to_string(),"sensitive":false}),
            json!({"name":"FAKE_AGY_LOG","value":log.display().to_string(),"sensitive":false}),
            json!({"name":"FAKE_AGY_TOKEN_FILE","value":token.display().to_string(),"sensitive":false}),
        ];
        let state = real_runtime_state(
            root.path(),
            &agy,
            json!({
                "authMethod":"oauth-business",
                "gcpProject":"project",
                "gcpLocation":"us-central1",
            }),
            environment,
        )
        .await;
        let mut states = subscribe_rpc(&state).await;
        let _idle = until_rpc_phase(&mut states, "idle").await;
        let started = crate::provider_auth::rpc(
            &state,
            "owner",
            "provider.auth.start",
            &json!({"instanceId":"antigravity"}),
            |_| async {},
        )
        .await
        .unwrap();
        let flow_id = match &started {
            crate::rpc_protocol::Reply::Success(value) => {
                value["flowId"].as_str().unwrap().to_owned()
            }
            other => panic!("unexpected reply: {other:?}"),
        };
        let waiting = until_rpc_phase(&mut states, "waiting").await;
        assert_eq!(waiting["interaction"]["type"], "browser");
        assert_eq!(waiting["interaction"]["acceptsCallback"], true);
        let authorization = url::Url::parse(waiting["authorizationUrl"].as_str().unwrap()).unwrap();
        let redirect = authorization
            .query_pairs()
            .find(|(key, _)| key == "redirect_uri")
            .unwrap()
            .1
            .into_owned();
        let callback_url = format!(
            "{redirect}?state=browser-state&code=test-code&iss=https%3A%2F%2Faccounts.google.com"
        );
        let verifying = crate::provider_auth::rpc(
            &state,
            "owner",
            "provider.auth.complete",
            &json!({
                "instanceId":"antigravity",
                "flowId":flow_id,
                "callbackUrl":callback_url,
            }),
            |_| async {},
        )
        .await
        .unwrap();
        assert!(matches!(
            verifying,
            crate::rpc_protocol::Reply::Success(ref value) if value["phase"] == "verifying"
        ));
        let succeeded = until_rpc_phase(&mut states, "succeeded").await;
        assert_eq!(succeeded["message"], SUCCESS_MESSAGE);
        let row = state.provider_status.latest_row("antigravity").unwrap();
        assert_eq!(row["auth"]["status"], "authenticated");
        assert_eq!(row["auth"]["type"], "oauth-business");
        assert_eq!(row["status"], "ready");
        assert!(token.exists());
        let entries: Vec<Value> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        assert!(entries.iter().any(|entry| entry["event"] == "callback"));
    }
}

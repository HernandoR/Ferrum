//! Claude Code sign-in, as the reference's `makeClaudeAuth`
//! (`apps/server/src/provider/ClaudeAuth.ts`): the unmodified
//! `claude auth login` runs, and T3 Code only passes the one-time code from
//! claude.ai to its input. It never reads, stores or sends Claude's
//! credentials: success is the CLI's exit code plus `claude auth status`.
use super::flow::{Authenticator, Callback, Context, SetupError};
use super::OnChanged;
use crate::provider_status::ProcessEnv;
use futures_util::future::BoxFuture;
use regex::Regex;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

/// `STATUS_TIMEOUT`.
const STATUS_TIMEOUT: Duration = Duration::from_secs(30);
/// `forceKillAfter`: how long a stopped CLI gets after SIGTERM.
const FORCE_KILL_AFTER: Duration = Duration::from_secs(3);
const MAX_URL_LENGTH: usize = 16_384;
const MAX_CODE_LENGTH: usize = 4_096;
const MAX_STATUS_OUTPUT: usize = 64 * 1024;
/// How often a captured browser link is looked for.
const CAPTURE_POLL: Duration = Duration::from_millis(100);
/// ClaudeAuth.ts gives the browser helper a second to arrive after stdout.
const OPENED_URL_FALLBACK_GRACE: Duration = Duration::from_secs(1);

static ANSI_ESCAPE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\))").expect("valid regex")
});

/// `CLAUDE_AUTH_METHODS`.
pub(crate) fn methods() -> Value {
    json!([
        {"id":"claudeai","name":"Claude subscription","description":"Use a Claude Pro, Max, Team, or Enterprise plan.","type":"agent"},
        {"id":"console","name":"Anthropic Console","description":"Use API usage billing from an Anthropic Console account.","type":"agent"},
        {"id":"sso","name":"Single sign-on","description":"Use your organization's SSO.","type":"agent"},
    ])
}

fn strip_ansi(value: &str) -> String {
    if value.contains('\x1b') {
        ANSI_ESCAPE.replace_all(value, "").into_owned()
    } else {
        value.to_owned()
    }
}

fn validated_sign_in_url(text: &str) -> Option<String> {
    if text.len() > MAX_URL_LENGTH || text.chars().any(char::is_whitespace) {
        return None;
    }
    let url = url::Url::parse(text).ok()?;
    let host = url.host_str()?;
    let allowed = ["claude.ai", "claude.com", "anthropic.com"]
        .iter()
        .any(|domain| host == *domain || host.ends_with(&format!(".{domain}")));
    (url.scheme() == "https" && url.username().is_empty() && url.password().is_none() && allowed)
        .then(|| text.to_owned())
}

/// `claudeSignInUrl`: a sign-in page link the CLI printed or opened;
/// anything else is ignored.
pub(crate) fn sign_in_url(value: &str) -> Option<String> {
    let cleaned = strip_ansi(value);
    validated_sign_in_url(cleaned.trim())
}

/// A sign-in page link anywhere in a CLI output line, after removing ANSI
/// styling and surrounding punctuation. The link itself is validated by
/// [`sign_in_url`]'s rules.
pub(crate) fn sign_in_url_from_line(line: &str) -> Option<String> {
    let cleaned = strip_ansi(line);
    let mut rest = cleaned.as_str();
    let mut fallback = None;
    while let Some(start) = rest.find("https://") {
        let candidate = &rest[start..];
        let end = candidate
            .find(|c: char| c.is_whitespace() || matches!(c, '<' | '>' | '"' | '\'' | '`'))
            .unwrap_or(candidate.len());
        let trimmed = candidate[..end].trim_end_matches(|c: char| {
            matches!(
                c,
                ')' | ']' | '}' | '>' | ',' | '.' | ';' | ':' | '!' | '?' | '"' | '\'' | '`'
            )
        });
        if let Some(url) = validated_sign_in_url(trimmed) {
            if url::Url::parse(&url).is_ok_and(|parsed| parsed.path().contains("oauth")) {
                return Some(url);
            }
            fallback.get_or_insert(url);
        }
        rest = &candidate["https://".len()..];
    }
    fallback
}

fn quote_shell_argument(value: &str) -> String {
    format!("'{}'", value.replace('\'', r#"'"'"'"#))
}

#[derive(Clone)]
pub(crate) struct ClaudeAuth {
    pub binary: String,
    /// The instance's Claude environment, with `CLAUDE_CONFIG_DIR` when it
    /// has its own home.
    pub environment: ProcessEnv,
    /// Re-checks the provider after its sign-in changed.
    pub on_changed: OnChanged,
}

impl Authenticator for ClaudeAuth {
    fn authenticate(
        &self,
        method_id: String,
        context: Context,
    ) -> BoxFuture<'static, Result<(), SetupError>> {
        let this = self.clone();
        Box::pin(async move { this.sign_in(&method_id, context).await })
    }

    fn logout(&self) -> BoxFuture<'static, Result<String, SetupError>> {
        let this = self.clone();
        Box::pin(async move {
            let failure = || SetupError::new("logout", "Could not sign out of Claude Code.");
            let result = this
                .run_auth_command(&["auth", "logout"])
                .await
                .map_err(|_| failure())?;
            (this.on_changed)().await;
            if result.map(|r| r.0) != Some(0) {
                return Err(failure());
            }
            Ok("Signed out of Claude Code.".to_owned())
        })
    }
}

/// The sign-in's scope: when it ends however it ends, the CLI's process
/// group is stopped (unless the CLI was already reaped), then its temporary
/// folder removed, then the provider checked again when the CLI may have
/// changed the sign-in (`reportChange`). Dropped with the sign-in (cancel,
/// expiry, logout), it does this through [`Context::defer`], so the flow
/// waits for it.
struct Running {
    child: Option<tokio::process::Child>,
    directory: Option<tempfile::TempDir>,
    change_pending: bool,
    on_changed: OnChanged,
    context: Context,
}

impl Running {
    fn child(&mut self) -> &mut tokio::process::Child {
        self.child.as_mut().expect("running until dropped")
    }

    async fn report_change(&mut self) {
        if std::mem::take(&mut self.change_pending) {
            (self.on_changed)().await;
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let child = self.child.take();
        let directory = self.directory.take();
        let report = std::mem::take(&mut self.change_pending).then(|| self.on_changed.clone());
        self.context.defer(async move {
            if let Some(mut child) = child {
                crate::provider_status::terminate_group(&mut child, FORCE_KILL_AFTER).await;
            }
            drop(directory);
            if let Some(on_changed) = report {
                on_changed().await;
            }
        });
    }
}

impl ClaudeAuth {
    fn command(&self, args: &[&str], env: &ProcessEnv, cwd: &Path) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(&self.binary);
        command
            .args(args)
            .env_clear()
            .envs(env)
            .current_dir(cwd)
            .kill_on_drop(true);
        #[cfg(unix)]
        command.process_group(0);
        command
    }

    /// A short `claude auth` command run to the end: its exit code and
    /// output, or `None` when it did not end in time.
    async fn run_auth_command(&self, args: &[&str]) -> std::io::Result<Option<(i32, String)>> {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
        let mut command = self.command(args, &self.environment, &home);
        command
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let mut child = command.spawn()?;
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let child = &mut child;
        let run = async {
            let read = async {
                let mut text = Vec::new();
                if let Some(stdout) = stdout {
                    let _ = stdout
                        .take(MAX_STATUS_OUTPUT as u64)
                        .read_to_end(&mut text)
                        .await;
                }
                String::from_utf8_lossy(&text).into_owned()
            };
            let drain = async {
                if let Some(mut stderr) = stderr {
                    let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
                }
            };
            let (stdout, (), status) = tokio::join!(read, drain, child.wait());
            (status.ok().and_then(|s| s.code()).unwrap_or(-1), stdout)
        };
        let result = tokio::time::timeout(STATUS_TIMEOUT, run).await.ok();
        if result.is_none() {
            // The timed-out scope stops the command's process group.
            crate::provider_status::terminate_group(child, FORCE_KILL_AFTER).await;
        }
        Ok(result)
    }

    async fn is_signed_in(&self) -> bool {
        let Ok(Some((0, stdout))) = self.run_auth_command(&["auth", "status", "--json"]).await
        else {
            return false;
        };
        serde_json::from_str::<Value>(stdout.trim())
            .ok()
            .and_then(|status| status["loggedIn"].as_bool())
            == Some(true)
    }

    async fn sign_in(&self, method_id: &str, context: Context) -> Result<(), SetupError> {
        let prepare = || SetupError::new("start", "Could not prepare Claude Code sign-in.");
        // "server": the client's browser runs on this machine, so the CLI's
        // localhost callback works. Anything else gets claude.ai's code page,
        // and the client pastes the code back.
        let same_machine = context.callback_mode.as_deref() == Some("server");
        // A helper stands in for the browser and records the link the CLI
        // wanted to open, so no browser opens on this machine. Windows has no
        // portable helper, so it always gets the pasted-code flow.
        let captures_browser = cfg!(unix);
        let directory = tempfile::Builder::new()
            .prefix("t3-claude-login-")
            .tempdir()
            .map_err(|_| prepare())?;
        let captured = directory.path().join("url");
        let mut env = self.environment.clone();
        if captures_browser {
            let helper = directory.path().join("browser");
            let partial = directory.path().join("url.partial");
            write_helper(&helper, &partial, &captured).map_err(|_| prepare())?;
            env.insert("BROWSER".into(), helper.display().to_string());
        } else {
            // The CLI reads BROWSER=true as "no browser" and only prints its link.
            env.insert("BROWSER".into(), "true".into());
        }

        let mut command = self.command(
            &["auth", "login", &format!("--{method_id}")],
            &env,
            directory.path(),
        );
        command
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let mut child = command
            .spawn()
            .map_err(|_| SetupError::new("start", "Could not start Claude Code sign-in."))?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        // The CLI can save an account even when the flow is cancelled.
        let mut running = Running {
            child: Some(child),
            directory: Some(directory),
            change_pending: true,
            on_changed: self.on_changed.clone(),
            context: context.clone(),
        };
        let (stdin_tx, mut stdin_rx) = mpsc::unbounded_channel::<String>();
        if let Some(mut stdin) = stdin {
            tokio::spawn(async move {
                while let Some(text) = stdin_rx.recv().await {
                    if stdin.write_all(text.as_bytes()).await.is_err() {
                        break;
                    }
                    let _ = stdin.flush().await;
                }
            });
        }
        let (printed_tx, mut printed) = mpsc::unbounded_channel::<String>();
        if let Some(stdout) = stdout {
            tokio::spawn(async move {
                let mut lines = BufReader::new(stdout).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if let Some(url) = sign_in_url_from_line(&line) {
                        let _ = printed_tx.send(url);
                    }
                }
            });
        }
        if let Some(mut stderr) = stderr {
            tokio::spawn(async move {
                let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
            });
        }

        let use_opened_url = same_machine && captures_browser;
        let read_captured = || async {
            let text = tokio::fs::read_to_string(&captured).await.ok()?;
            sign_in_url(&text)
        };
        let opened = async {
            loop {
                if let Some(url) = read_captured().await {
                    return url;
                }
                tokio::time::sleep(CAPTURE_POLL).await;
            }
        };
        let printed_link = async {
            match printed.recv().await {
                Some(url) => url,
                None => std::future::pending().await,
            }
        };
        let link = async {
            if use_opened_url {
                // Prefer the browser helper's link, but do not hang when the
                // CLI skips the helper and only prints its link. Give the
                // helper a moment to write the captured link first.
                tokio::pin!(opened);
                tokio::select! {
                    biased;
                    url = &mut opened => (url, true),
                    printed = printed_link => {
                        let opened = match tokio::time::timeout(OPENED_URL_FALLBACK_GRACE, &mut opened).await {
                            Ok(url) => Some(url),
                            // A poll can be asleep or still reading at the deadline.
                            // Recheck the file before offering to accept a pasted code.
                            Err(_) => read_captured().await,
                        };
                        match opened {
                            Some(url) => (url, true),
                            None => (printed, false),
                        }
                    }
                }
            } else {
                (printed_link.await, false)
            }
        };
        tokio::pin!(link);
        let mut exited = None;
        let (url, opened_link) = tokio::select! {
            biased;
            link = &mut link => link,
            status = running.child().wait() => {
                match tokio::time::timeout(CAPTURE_POLL, &mut link).await {
                    Ok(link) => {
                        exited = Some(status);
                        link
                    }
                    Err(_) => {
                        return Err(SetupError::new(
                            "start",
                            "Claude Code stopped before it showed a sign-in link.",
                        ));
                    }
                }
            }
        };
        let accepts_callback =
            !use_opened_url || (!opened_link && !is_localhost_callback_url(&url));
        let complete = accepts_callback.then(|| paste_code(stdin_tx.clone(), context.clone()));
        context.set_interaction(
            json!({
                "type":"browser","id":context.flow_id,"url":url,
                "requiresConsent":false,"callbackKind":"code",
                // The localhost link needs no code. claude.ai's code page shows one to paste back.
                "acceptsCallback":accepts_callback,
            }),
            None,
            complete,
        );

        let status = match exited {
            Some(status) => status.map_err(|_| {
                SetupError::new("start", "Claude Code sign-in stopped unexpectedly.")
            })?,
            None => running.child().wait().await.map_err(|_| {
                SetupError::new("start", "Claude Code sign-in stopped unexpectedly.")
            })?,
        };
        context.verifying();
        // The CLI may have changed the sign-in even when a check below fails.
        running.report_change().await;
        if status.code() != Some(0) {
            return Err(SetupError::new(
                "start",
                "Claude Code could not finish sign-in. Start sign-in again.",
            ));
        }
        if !self.is_signed_in().await {
            return Err(SetupError::new(
                "start",
                "Claude Code did not report a signed-in account. Start sign-in again.",
            ));
        }
        Ok(())
    }
}

fn is_localhost_callback_url(url: &str) -> bool {
    let Ok(url) = url::Url::parse(url) else {
        return false;
    };
    url.query_pairs()
        .find(|(key, _)| key == "redirect_uri")
        .and_then(|(_, redirect)| url::Url::parse(&redirect).ok())
        .is_some_and(|redirect| {
            matches!(
                redirect.host_str(),
                Some("localhost" | "127.0.0.1" | "[::1]")
            )
        })
}

/// The `complete` of the pasted-code page: the one-time code goes to the
/// CLI's input, once. Never logged.
fn paste_code(stdin: mpsc::UnboundedSender<String>, context: Context) -> Callback {
    let submitted = Arc::new(AtomicBool::new(false));
    Arc::new(move |pasted: Value| {
        let stdin = stdin.clone();
        let context = context.clone();
        let submitted = submitted.clone();
        Box::pin(async move {
            let code = pasted.as_str().unwrap_or("").trim().to_owned();
            if submitted.load(Ordering::SeqCst) {
                return Err(SetupError::new(
                    "complete",
                    "A code was already sent. Start sign-in again to retry.",
                ));
            }
            if code.is_empty()
                || code.len() > MAX_CODE_LENGTH
                || code.chars().any(char::is_whitespace)
            {
                return Err(SetupError::new(
                    "complete",
                    "Paste the code that claude.ai shows, then try again.",
                ));
            }
            submitted.store(true, Ordering::SeqCst);
            let _ = stdin.send(format!("{code}\n"));
            context.verifying();
            Ok(())
        })
    })
}

/// The stand-in browser: it writes the link it is given to `captured`.
fn write_helper(helper: &Path, partial: &Path, captured: &Path) -> std::io::Result<()> {
    let script = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$1\" > {partial} && mv {partial} {captured}\n",
        partial = quote_shell_argument(&partial.display().to_string()),
        captured = quote_shell_argument(&captured.display().to_string()),
    );
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o700);
    std::io::Write::write_all(&mut options.open(helper)?, script.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_in_links_are_https_pages_of_claude_and_anthropic_only() {
        for good in [
            "https://claude.ai/oauth/authorize?code=true",
            "  https://console.anthropic.com/oauth/code/callback  ",
            "https://platform.claude.com/x",
        ] {
            assert_eq!(sign_in_url(good).as_deref(), Some(good.trim()), "{good}");
        }
        for bad in [
            "http://claude.ai/oauth",
            "https://evilclaude.ai/x",
            "https://claude.ai.example.com/x",
            "https://user:pw@claude.ai/x",
            "https://claude.ai/a b",
            "javascript:alert(1)",
            "",
        ] {
            assert_eq!(sign_in_url(bad), None, "{bad}");
        }
        assert_eq!(
            sign_in_url(&format!("https://claude.ai/{}", "a".repeat(MAX_URL_LENGTH))),
            None
        );
    }

    #[test]
    fn sign_in_links_are_found_in_prefixed_and_ansi_output() {
        for (line, expected) in [
            (
                "\x1b[36mhttps://claude.ai/oauth/authorize?code=true\x1b[0m",
                "https://claude.ai/oauth/authorize?code=true",
            ),
            (
                "Open (https://claude.ai/oauth/authorize?code=true) to continue",
                "https://claude.ai/oauth/authorize?code=true",
            ),
            (
                "\x1b[33mIf the browser didn't open, visit: \x1b[4mhttps://claude.ai/oauth/authorize?code=true\x1b[0m\x1b[0m",
                "https://claude.ai/oauth/authorize?code=true",
            ),
            (
                "See https://docs.anthropic.com/ for help: https://claude.ai/oauth/authorize",
                "https://claude.ai/oauth/authorize",
            ),
            (
                "https://claude.ai/oauth/authorize?code=true.",
                "https://claude.ai/oauth/authorize?code=true",
            ),
        ] {
            assert_eq!(sign_in_url_from_line(line).as_deref(), Some(expected), "{line:?}");
        }
        for bad in [
            "Open (https://example.com/oauth/authorize) to continue",
            "https://claude.ai.example.com/oauth",
            "http://claude.ai/oauth",
            "no link here",
        ] {
            assert_eq!(sign_in_url_from_line(bad), None, "{bad}");
        }
    }

    #[test]
    fn sign_in_url_accepts_ansi_around_the_whole_link() {
        assert_eq!(
            sign_in_url("\x1b[36mhttps://claude.ai/oauth/authorize\x1b[0m").as_deref(),
            Some("https://claude.ai/oauth/authorize")
        );
        assert_eq!(sign_in_url("Open https://claude.ai/oauth/authorize"), None);
    }

    #[test]
    fn localhost_callbacks_are_recognized_by_redirect_uri() {
        for url in [
            "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54545%2Fcallback",
            "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2F127.0.0.1%3A54545%2Fcallback",
            "https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2F%5B%3A%3A1%5D%3A54545%2Fcallback",
        ] {
            assert!(is_localhost_callback_url(url), "{url}");
        }
        assert!(!is_localhost_callback_url(
            "https://claude.ai/oauth/authorize?code=true&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback"
        ));
    }

    #[test]
    fn the_helper_quotes_its_paths() {
        assert_eq!(quote_shell_argument("/tmp/it's"), r#"'/tmp/it'"'"'s'"#);
    }
}

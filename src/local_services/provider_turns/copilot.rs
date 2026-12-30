//! GitHub Copilot CLI, using the SDK v4 protocol over stdio. Each turn attaches
//! to the persisted session and detaches on completion. The same framing is
//! used by the read-only status probe and the provider sign-in flow.
pub(crate) mod agents;
mod history;
mod turn;
use super::{program, Cli, Launch};
use crate::workspace::TurnSpec;
pub(super) use history::rollback;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
pub(super) use turn::run;

pub(crate) const TOKEN_NAMES: [&str; 3] = ["COPILOT_GITHUB_TOKEN", "GH_TOKEN", "GITHUB_TOKEN"];
const WITHHELD: [&str; 2] = ["COPILOT_ASSISTED_APPROVAL", "ELECTRON_RUN_AS_NODE"];

const MAX_FRAME: usize = 16 * 1024 * 1024;
const MAX_HEADER: usize = 8192;
const TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    Missing,
    Incompatible,
    Closed,
    Rejected,
    Timeout,
    SignIn,
    SessionBusy,
    Boundary,
    Permissions,
    Attachment,
    Agent,
    Turn,
}

impl Failure {
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Missing => {
                "GitHub Copilot CLI was not found. Install it or set its command in Settings."
            }
            Self::Incompatible => "This GitHub Copilot CLI does not support protocol version 4.",
            Self::Closed => "GitHub Copilot CLI closed the connection or sent an invalid response.",
            Self::Rejected => "GitHub Copilot CLI refused the request.",
            Self::Timeout => "GitHub Copilot CLI took too long to respond.",
            Self::SignIn => "Sign in to GitHub Copilot in Settings before starting a turn.",
            Self::Boundary => "GitHub Copilot could not identify the requested history boundary.",
            Self::SessionBusy => "This GitHub Copilot session is already open in another client.",
            Self::Permissions => "GitHub Copilot could not apply the requested permission or interaction mode.",
            Self::Agent => "GitHub Copilot could not load this local agent. Choose another agent or Default.",
            Self::Attachment => "Could not read an image attachment for GitHub Copilot.",
            Self::Turn => "GitHub Copilot could not complete this turn. Check your model and account in Settings.",
        }
    }
}

impl From<std::io::Error> for Failure {
    fn from(_: std::io::Error) -> Self {
        Self::Closed
    }
}

/// Never log raw frames: auth, prompts, tool output and environment variables can be sensitive.
pub(crate) struct Client {
    cli: Cli,
    id: u64,
    events: VecDeque<Value>,
    queued_bytes: usize,
    pub(crate) version: Option<String>,
}

impl Drop for Client {
    fn drop(&mut self) {
        if self.cli.alive() {
            self.cli.kill_now();
        }
    }
}

async fn read_frame(reader: &mut (impl tokio::io::AsyncBufRead + Unpin)) -> Result<Value, Failure> {
    let mut length = None;
    let mut budget = MAX_HEADER;
    loop {
        let mut line = String::new();
        let read = (&mut *reader)
            .take(budget as u64)
            .read_line(&mut line)
            .await?;
        if read == 0 || !line.ends_with('\n') {
            return Err(Failure::Closed);
        }
        budget -= read;
        if line.trim().is_empty() {
            break;
        }
        let (key, value) = line.split_once(':').ok_or(Failure::Closed)?;
        if key.eq_ignore_ascii_case("content-length") {
            if length.is_some() {
                return Err(Failure::Closed);
            }
            length = value
                .trim()
                .parse::<usize>()
                .ok()
                .filter(|n| (1..=MAX_FRAME).contains(n));
            if length.is_none() {
                return Err(Failure::Closed);
            }
        }
    }
    let mut data = vec![0; length.ok_or(Failure::Closed)?];
    reader.read_exact(&mut data).await?;
    let frame: Value = serde_json::from_slice(&data).map_err(|_| Failure::Closed)?;
    if frame["jsonrpc"] != "2.0" {
        return Err(Failure::Closed);
    }
    Ok(frame)
}

impl Client {
    pub(crate) async fn start(spec: &TurnSpec, binary: &str) -> Result<Self, Failure> {
        // A server's own GitHub token must never override the selected
        // account. Explicit instance variables are applied after removals.
        let mut launch = TurnSpec {
            cwd: spec.cwd.clone(),
            env_remove: spec.env_remove.clone(),
            env: spec
                .env
                .iter()
                .filter(|(key, _)| !WITHHELD.iter().any(|name| key.eq_ignore_ascii_case(name)))
                .cloned()
                .collect(),
            ..Default::default()
        };
        launch
            .env_remove
            .extend(TOKEN_NAMES.into_iter().chain(WITHHELD).map(String::from));
        let cli = Cli::spawn(
            &launch,
            Launch {
                program: program(binary, "copilot"),
                args: vec![
                    "--headless".into(),
                    "--no-auto-update".into(),
                    "--stdio".into(),
                    "--no-auto-login".into(),
                ],
                home_var: "",
                home: "",
                extra_env: vec![],
                log: None,
            },
        )
        .map_err(|err| {
            if err.kind() == std::io::ErrorKind::NotFound {
                Failure::Missing
            } else {
                Failure::Closed
            }
        })?;
        let mut client = Self {
            cli,
            id: 0,
            events: VecDeque::new(),
            queued_bytes: 0,
            version: None,
        };
        let hello = client
            .call(
                "connect",
                json!({"supportedTaskKinds":["agent","client","shell"]}),
            )
            .await?;
        if hello["protocolVersion"] != 4 {
            return Err(Failure::Incompatible);
        }
        client.version = hello["version"].as_str().map(str::to_owned);
        Ok(client)
    }

    async fn write(&mut self, frame: Value) -> Result<(), Failure> {
        let body = serde_json::to_vec(&frame).map_err(|_| Failure::Closed)?;
        if body.len() > MAX_FRAME {
            return Err(Failure::Rejected);
        }
        let input = self.cli.stdin.as_mut().ok_or(Failure::Closed)?;
        input
            .write_all(format!("Content-Length: {}\r\n\r\n", body.len()).as_bytes())
            .await?;
        input.write_all(&body).await?;
        input.flush().await?;
        Ok(())
    }

    async fn read(&mut self) -> Result<Value, Failure> {
        loop {
            let frame = read_frame(self.cli.lines.get_mut()).await?;
            if frame["method"] == "userInput.request" && frame.get("id").is_some() {
                return Ok(
                    json!({"method":"session.event","params":{"sessionId":frame["params"]["sessionId"],
                    "event":{"type":"userInput.request","rpcId":frame["id"],"data":frame["params"]}}}),
                );
            }
            if frame.get("method").is_some() && frame.get("id").is_some() {
                // Reject unsupported host requests explicitly so a newer CLI
                // cannot hang the stream.
                self.write(json!({"jsonrpc":"2.0","id":frame["id"],"error":{"code":-32601,"message":"Method not found"}})).await?;
                continue;
            }
            return Ok(frame);
        }
    }

    pub(crate) async fn call(&mut self, method: &str, params: Value) -> Result<Value, Failure> {
        tokio::time::timeout(TIMEOUT, self.call_inner(method, params))
            .await
            .map_err(|_| Failure::Timeout)?
    }

    /// The sign-in controller owns the five minute timeout for a device code.
    pub(crate) async fn advance_login(&mut self, id: &str) -> Result<Value, Failure> {
        self.call_inner("account.authenticate.advance", json!({"flowId":id}))
            .await
    }

    async fn call_inner(&mut self, method: &str, params: Value) -> Result<Value, Failure> {
        self.id += 1;
        self.write(json!({"jsonrpc":"2.0","id":self.id,"method":method,"params":params}))
            .await?;
        loop {
            let mut frame = self.read().await?;
            if frame["method"] == "session.event" {
                self.queued_bytes += frame["params"].to_string().len();
                if self.queued_bytes > MAX_FRAME || self.events.len() >= 4096 {
                    return Err(Failure::Closed);
                }
                self.events.push_back(frame["params"].take());
                continue;
            }
            if frame.get("id").is_none() {
                continue;
            }
            if frame["id"] != self.id {
                return Err(Failure::Closed);
            }
            if frame.get("error").is_some() {
                return Err(Failure::Rejected);
            }
            return frame
                .get_mut("result")
                .map(Value::take)
                .ok_or(Failure::Closed);
        }
    }

    async fn next_event(&mut self, session: &str) -> Result<Value, Failure> {
        loop {
            let mut params = if let Some(event) = self.events.pop_front() {
                self.queued_bytes -= event.to_string().len();
                event
            } else {
                let mut frame = self.read().await?;
                if frame["method"] != "session.event" {
                    continue;
                }
                frame["params"].take()
            };
            if params["sessionId"] == session {
                return Ok(params["event"].take());
            }
        }
    }
}
#[cfg(all(test, unix))]
pub(crate) mod tests;

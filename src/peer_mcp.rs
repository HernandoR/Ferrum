//! Calls a linked environment's T3 MCP tools as this environment's outside
//! agent (`PeerMcpClient` in the reference).
//!
//! Each call carries the calling agent's limits in `T3-Mode-Limit`, so the
//! peer enforces the narrower of those and the link's own access. One MCP
//! session is kept per peer and address and reused across calls; the peer
//! keeps sessions in memory, so after it restarts it answers 404 and a new
//! session is opened for the same call.
use crate::peer_links::{PeerLinkError, PeerLinks};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Mutex;

/// The only MCP protocol version a T3 Code `/mcp` registers.
const PROTOCOL_VERSION: &str = "2025-06-18";
const MODE_LIMIT_HEADER: &str = "t3-mode-limit";
const SENDER_THREAD_HEADER: &str = "t3-sender-thread";

/// `OrchestratorMcpFailure`'s codes; a peer's refusal keeps its own.
const FAILURE_CODES: [&str; 16] = [
    "capability_denied",
    "parent_not_active",
    "provider_unavailable",
    "model_unavailable",
    "runtime_mode_escalation_denied",
    "interaction_mode_escalation_denied",
    "task_not_found",
    "task_not_cancellable",
    "thread_not_found",
    "run_not_found",
    "thread_not_sendable",
    "thread_not_interruptible",
    "invalid_request",
    "orchestration_error",
    "thread_credential_required",
    "target_required",
];

/// How a forwarded call fails, as the agent here hears it (`OrchestratorMcpFailure`).
pub(crate) type Failure = (&'static str, String);

const LINKED_ENVIRONMENTS_OFF_THERE: &str =
    "The linked environment has linked environments turned off, by its organization's policy or, on an older version, in its Settings → Labs.";
const NO_LONGER_ACCEPTED: &str =
    "The linked environment no longer accepts this link. It may have been revoked there; link it again.";
const NOTHING_SENT: &str =
    "The call did not run there. Retry once in a moment; if it fails again, tell the user instead of retrying.";
const OUTCOME_UNKNOWN: &str =
    "The call may still have run there. Retry a read once. Do not repeat a send or launch unless reading there shows it did not arrive; if you cannot tell, tell the user the outcome is unknown.";

fn unreachable_failure(did_not_answer: &str) -> Failure {
    (
        "orchestration_error",
        format!(
            "{did_not_answer} It may be offline or asleep, or its address may have changed, and the call did not run there. Retrying right away rarely helps: go on with other work and try again later, or tell the user it is unreachable."
        ),
    )
}

fn session_not_started_failure() -> Failure {
    (
        "orchestration_error",
        format!(
            "The linked environment answered a reachability check, then did not start a session. It may be waking up or restarting. {NOTHING_SENT}"
        ),
    )
}

fn reply_lost_failure() -> Failure {
    (
        "orchestration_error",
        format!(
            "The connection to the linked environment dropped before its reply arrived. {OUTCOME_UNKNOWN}"
        ),
    )
}

fn gateway_failure(status: u16, tool_request_sent: bool) -> Failure {
    let tail = if tool_request_sent {
        OUTCOME_UNKNOWN
    } else {
        NOTHING_SENT
    };
    (
        "orchestration_error",
        format!(
            "The linked environment's address answered HTTP {status} instead of T3 Code. That is usually a tunnel or proxy in front of it reporting that T3 Code there is down, restarting, or took too long. {tail}"
        ),
    )
}

/// How one attempt ended.
enum Ended {
    /// The peer answered with a refusal: the link works, so only this call fails.
    Refused(Failure),
    /// The link or the peer failed; the listing records why.
    Failed(Failure),
    /// No address answered as this peer: reachability is checked live, so `last_error` stays clear.
    Unreachable(String),
    /// The handshake dropped or timed out before a tool request left.
    SessionNotStarted,
    /// A 5xx from a proxy/tunnel in front of the peer.
    Gateway {
        status: u16,
        tool_request_sent: bool,
    },
    /// The connection failed after the tool request left.
    ReplyLost,
}

impl From<reqwest::Error> for Ended {
    fn from(_: reqwest::Error) -> Self {
        Ended::ReplyLost
    }
}

/// A peer link problem, as the agent that asked hears it.
fn from_link_error(error: PeerLinkError) -> Failure {
    if error.reason == "unreachable" {
        return unreachable_failure(&error.message);
    }
    let code = match error.reason {
        "unknown_link" => "invalid_request",
        "expired" | "incompatible" => "capability_denied",
        _ => "orchestration_error",
    };
    (code, error.message)
}

fn failure_code(code: &str) -> Option<&'static str> {
    FAILURE_CODES.iter().copied().find(|c| *c == code)
}

/// The body of an MCP response: JSON, or a single server-sent event carrying JSON.
fn response_json(content_type: Option<&str>, text: &str) -> String {
    if content_type.is_some_and(|t| t.contains("text/event-stream")) {
        text.lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .map(str::trim)
            .collect()
    } else {
        text.to_owned()
    }
}

/// MCP sessions with linked environments, one per peer and address.
#[derive(Default)]
pub(crate) struct PeerMcpClient {
    sessions: Mutex<HashMap<String, String>>,
}

impl PeerMcpClient {
    async fn post(
        links: &PeerLinks,
        environment_id: &str,
        url: &str,
        token: &str,
        body: &Value,
        headers: &[(&str, &str)],
    ) -> Result<reqwest::Response, reqwest::Error> {
        let mut request = links
            .http()
            .post(format!("{url}/mcp"))
            .header("accept", "application/json, text/event-stream")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(body.to_string());
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = request.send().await?;
        // A peer that renews a used link says when it now ends; one that does not sends nothing.
        if let Some(expires_at) = response
            .headers()
            .get(crate::peer_thread_relay::LINK_EXPIRES_AT_HEADER)
            .and_then(|v| v.to_str().ok())
        {
            links.record_expiry(environment_id, expires_at);
        }
        Ok(response)
    }

    async fn open_session(
        links: &PeerLinks,
        environment_id: &str,
        url: &str,
        token: &str,
        limit: &str,
    ) -> Result<String, Ended> {
        let handshake = async {
            let initialized = Self::post(
                links,
                environment_id,
                url,
                token,
                &json!({
                    "jsonrpc": "2.0",
                    "id": 0,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": PROTOCOL_VERSION,
                        "capabilities": {},
                        "clientInfo": {"name": "t3code-peer", "version": "1"},
                    },
                }),
                &[(MODE_LIMIT_HEADER, limit)],
            )
            .await
            .map_err(|_| Ended::SessionNotStarted)?;
            let status = initialized.status().as_u16();
            let session = initialized
                .headers()
                .get("mcp-session-id")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            if status == 403 {
                return Err(Ended::Failed((
                    "orchestration_error",
                    LINKED_ENVIRONMENTS_OFF_THERE.into(),
                )));
            }
            if status >= 500 {
                return Err(Ended::Gateway {
                    status,
                    tool_request_sent: false,
                });
            }
            let Some(session) = session.filter(|_| status == 200) else {
                return Err(Ended::Failed(if status == 401 {
                    ("capability_denied", NO_LONGER_ACCEPTED.into())
                } else {
                    (
                        "orchestration_error",
                        format!("The linked environment refused to start an MCP session (HTTP {status})."),
                    )
                }));
            };
            let notified = Self::post(
                links,
                environment_id,
                url,
                token,
                &json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
                &[
                    (MODE_LIMIT_HEADER, limit),
                    ("mcp-session-id", &session),
                    ("mcp-protocol-version", PROTOCOL_VERSION),
                ],
            )
            .await
            .map_err(|_| Ended::SessionNotStarted)?;
            let notified_status = notified.status().as_u16();
            if notified_status >= 500 {
                return Err(Ended::Gateway {
                    status: notified_status,
                    tool_request_sent: false,
                });
            }
            Ok(session)
        };
        // Only the handshake is bounded: a forwarded tool call may wait for minutes.
        tokio::time::timeout(crate::peer_links::probe_timeout(url), handshake)
            .await
            .unwrap_or(Err(Ended::SessionNotStarted))
    }

    /// Calls `tool` in the linked environment `environment_id` with
    /// `arguments`, limited to `limit` (`<runtime>/<interaction>`), for the
    /// thread `sender` names (`T3-Sender-Thread`) when a thread asks.
    pub(crate) async fn call(
        &self,
        links: &PeerLinks,
        environment_id: &str,
        tool: &str,
        arguments: Value,
        context: &crate::mcp_oauth::PeerHeaders,
    ) -> Result<Value, Failure> {
        let ended = self
            .attempt(links, environment_id, tool, arguments, context)
            .await;
        match ended {
            Ok(value) => {
                links.record_outcome(environment_id, None);
                Ok(value)
            }
            Err(Ended::Refused(failure)) => {
                links.record_outcome(environment_id, None);
                Err(failure)
            }
            Err(Ended::Failed(failure)) => {
                links.record_outcome(environment_id, Some(&failure.1));
                Err(failure)
            }
            // Listing checks reachability live now, so reachability/transport errors
            // must not overwrite `last_error` and outlast the peer waking up.
            Err(Ended::Unreachable(did_not_answer)) => Err(unreachable_failure(&did_not_answer)),
            Err(Ended::SessionNotStarted) => Err(session_not_started_failure()),
            Err(Ended::Gateway {
                status,
                tool_request_sent,
            }) => Err(gateway_failure(status, tool_request_sent)),
            Err(Ended::ReplyLost) => Err(reply_lost_failure()),
        }
    }

    async fn attempt(
        &self,
        links: &PeerLinks,
        environment_id: &str,
        tool: &str,
        arguments: Value,
        context: &crate::mcp_oauth::PeerHeaders,
    ) -> Result<Value, Ended> {
        let limit = context.limit.as_str();
        let resolved = links.resolve(environment_id).await.map_err(|e| {
            if e.reason == "unreachable" {
                Ended::Unreachable(e.message)
            } else {
                Ended::Failed(from_link_error(e))
            }
        })?;
        let key = format!("{environment_id} {}", resolved.url);
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool, "arguments": arguments},
        });
        let call_once = |session: String| {
            let body = &body;
            let resolved = &resolved;
            async move {
                let mut headers = vec![
                    (MODE_LIMIT_HEADER, context.limit.as_str()),
                    ("mcp-session-id", session.as_str()),
                    ("mcp-protocol-version", PROTOCOL_VERSION),
                ];
                // So a message sent there names the thread that sent it.
                if let Some(cursor) = context.question_cursor.as_deref() {
                    headers.push(("t3-question-cursor", cursor));
                }
                if let Some(sender) = context.sender.as_deref() {
                    headers.insert(1, (SENDER_THREAD_HEADER, sender));
                }
                Self::post(
                    links,
                    environment_id,
                    &resolved.url,
                    &resolved.token,
                    body,
                    &headers,
                )
                .await
            }
        };
        let existing = self.sessions.lock().unwrap().get(&key).cloned();
        let session = match existing {
            Some(session) => session,
            None => {
                let session = Self::open_session(
                    links,
                    environment_id,
                    &resolved.url,
                    &resolved.token,
                    limit,
                )
                .await?;
                self.sessions
                    .lock()
                    .unwrap()
                    .insert(key.clone(), session.clone());
                session
            }
        };
        let mut response = call_once(session).await?;
        if response.status().as_u16() == 404 {
            // The peer restarted and forgot the session: start a new one for this call.
            let renewed =
                Self::open_session(links, environment_id, &resolved.url, &resolved.token, limit)
                    .await?;
            self.sessions.lock().unwrap().insert(key, renewed.clone());
            response = call_once(renewed).await?;
        }
        match response.status().as_u16() {
            200 => {}
            401 => {
                return Err(Ended::Failed((
                    "capability_denied",
                    NO_LONGER_ACCEPTED.into(),
                )))
            }
            403 => {
                return Err(Ended::Failed((
                    "orchestration_error",
                    LINKED_ENVIRONMENTS_OFF_THERE.into(),
                )))
            }
            status if status >= 500 => {
                return Err(Ended::Gateway {
                    status,
                    tool_request_sent: true,
                })
            }
            status => {
                return Err(Ended::Failed((
                    "orchestration_error",
                    format!("The linked environment answered HTTP {status}."),
                )))
            }
        }
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let text = response.text().await?;
        let unexpected = || {
            Ended::Failed((
                "orchestration_error",
                "The linked environment answered in an unexpected shape.".into(),
            ))
        };
        let body: Value = serde_json::from_str(&response_json(content_type.as_deref(), &text))
            .map_err(|_| unexpected())?;
        if let Some(error) = body.get("error").filter(|e| !e.is_null()) {
            let message = error["message"].as_str().ok_or_else(unexpected)?;
            if !error["code"].is_number() {
                return Err(unexpected());
            }
            return Err(Ended::Refused(("invalid_request", message.to_owned())));
        }
        let Some(result) = body.get("result").filter(|r| !r.is_null()) else {
            return Err(Ended::Failed((
                "orchestration_error",
                "The linked environment returned no result.".into(),
            )));
        };
        let content = result["content"].as_array().ok_or_else(unexpected)?;
        let text: String = content
            .iter()
            .map(|part| part["text"].as_str().unwrap_or_default())
            .collect();
        if result["isError"] == true {
            // A refusal keeps the peer's own code, so the agent sees why it was refused.
            let refused = serde_json::from_str::<Value>(&text).ok().and_then(|v| {
                Some((
                    failure_code(v["code"].as_str()?)?,
                    v["message"].as_str()?.to_owned(),
                ))
            });
            return Err(Ended::Refused(refused.unwrap_or_else(|| {
                (
                    "orchestration_error",
                    if text.is_empty() {
                        "The linked environment refused the call.".into()
                    } else {
                        text
                    },
                )
            })));
        }
        serde_json::from_str::<Value>(&text)
            .ok()
            .filter(|answer| crate::mcp_oauth::answer_matches(tool, answer))
            .ok_or_else(|| {
            Ended::Failed((
                "orchestration_error",
                "The linked environment's answer did not match this version. Update both environments.".into(),
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_event_stream_body_is_its_data_lines() {
        assert_eq!(
            response_json(
                Some("text/event-stream"),
                "event: message\ndata: {\"a\":\ndata: 1}\n\n"
            ),
            "{\"a\":1}"
        );
        assert_eq!(response_json(Some("application/json"), "{}"), "{}");
    }

    #[test]
    fn link_errors_map_to_failure_codes() {
        let code = |reason| from_link_error(PeerLinkError::new(reason, "m")).0;
        assert_eq!(code("unknown_link"), "invalid_request");
        assert_eq!(code("expired"), "capability_denied");
        assert_eq!(code("unreachable"), "orchestration_error");
    }
}

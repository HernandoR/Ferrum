use super::{origin, McpHost};
use axum::{
    body::Bytes,
    extract::State,
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

fn body(value: Value) -> Response {
    (
        [(header::CONTENT_TYPE, "application/json")],
        format!("{value}\n"),
    )
        .into_response()
}
/// Messages streamed as server-sent events: a notification the call raised,
/// then its answer, as the reference streams a call that changed the tool list.
fn events(messages: &[Value]) -> Response {
    let text: String = messages
        .iter()
        .map(|message| format!("event: message\ndata: {message}\n\n"))
        .collect();
    ([(header::CONTENT_TYPE, "text/event-stream")], text).into_response()
}
fn rpc_error(id: &Value, code: i32, message: &str) -> Response {
    body(json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}}))
}
pub(super) async fn handle<S: McpHost>(
    State(s): State<Arc<S>>,
    h: HeaderMap,
    method: Method,
    bytes: Bytes,
) -> Response {
    if h.contains_key("origin") {
        return StatusCode::FORBIDDEN.into_response();
    }
    let issuer = origin(&h);
    let token = h
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, t)| t.trim())
        .unwrap_or("");
    let granted = (!token.is_empty())
        .then(|| s.oauth().mcp_access(token, &issuer))
        .flatten();
    let Some(granted) = granted else {
        let mut fields = Vec::new();
        if token.is_empty() || token.contains('.') {
            fields.push(format!(
                "resource_metadata=\"{issuer}/.well-known/oauth-protected-resource/mcp\""
            ));
        }
        if !token.is_empty() {
            fields.push("error=\"invalid_token\"".into());
        }
        let challenge = if fields.is_empty() {
            "Bearer".into()
        } else {
            format!("Bearer {}", fields.join(", "))
        };
        return (StatusCode::UNAUTHORIZED,[("cache-control","no-store"),("vary","Accept-Encoding"),("www-authenticate",challenge.as_str())],
            Json(json!({"error":"invalid_mcp_credential","message":"A valid T3 Code MCP credential is required."}))).into_response();
    };
    // A managed policy turns links off here: they wait until it no longer does.
    if granted.peer_link && !s.linked_environments_enabled() {
        let message = s.linked_environments_denial().unwrap_or_else(|| {
            "Your organization's policy does not allow linked environments.".to_owned()
        });
        return (
            StatusCode::FORBIDDEN,
            [("cache-control", "no-store"), ("vary", "Accept-Encoding")],
            Json(json!({"error":"linked_environments_off","message":message})),
        )
            .into_response();
    }
    let forge = super::tools::thread_has_forge(&*s, &granted).await;
    let link_expires_ms = granted.link_expires_ms;
    let mut response: Response = async {
    let sid = h.get("mcp-session-id").and_then(|v| v.to_str().ok());
    if let Some(sid) = sid {
        if !s.oauth().session_held(sid, token) {
            if method == Method::POST {
                let id = serde_json::from_slice::<Value>(&bytes)
                    .ok()
                    .and_then(|v| v.get("id").cloned())
                    .unwrap_or(Value::Null);
                return (
                    StatusCode::NOT_FOUND,
                    [(header::CONTENT_TYPE, "application/json")],
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": -32600,
                            "message": "Unknown or expired MCP-Session-Id; send initialize without an MCP-Session-Id header to start a new session"
                        }
                    })
                    .to_string(),
                )
                    .into_response();
            }
            return StatusCode::NOT_FOUND.into_response();
        }
        if method == Method::DELETE {
            s.oauth().close_session(sid);
            return StatusCode::NO_CONTENT.into_response();
        }
    } else if method == Method::DELETE {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if method != Method::POST {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    let Ok(req) = serde_json::from_slice::<Value>(&bytes) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let id = &req["id"];
    let operation = req["method"].as_str().unwrap_or_default();
    if req["jsonrpc"] != "2.0" {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if operation == "initialize" {
        let Ok(sid) = s.oauth().open_session(token) else {
            return rpc_error(id, -32603, "The session could not be opened.");
        };
        let mut r = body(
            json!({"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2025-06-18","capabilities":{"logging":{},"tools":{"listChanged":true},"completions":{}},"serverInfo":{"name":"T3 Code","version":crate::environment::SERVER_VERSION}}}),
        );
        r.headers_mut()
            .insert("mcp-session-id", HeaderValue::from_str(&sid).unwrap());
        return r;
    }
    if sid.is_none() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if id.is_null() && operation.starts_with("notifications/") {
        return StatusCode::ACCEPTED.into_response();
    }
    let result = match operation {
        "ping" => json!({}),
        "tools/list" => {
            let exposure = super::tools::ToolExposureMode::parse(
                h.get("t3-tool-exposure").and_then(|v| v.to_str().ok()),
            );
            let direct_only = h
                .get("t3-direct-tools")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.trim() == "1");
            json!({"tools":super::tools::listed(&*s, &granted, exposure, direct_only, forge)})
        }
        "tools/call" => {
            let exposure = super::tools::ToolExposureMode::parse(
                h.get("t3-tool-exposure").and_then(|v| v.to_str().ok()),
            );
            let outer_name = req["params"]["name"].as_str().unwrap_or("");
            let outer_args = &req["params"]["arguments"];
            let limit = h
                .get(super::tools::MODE_LIMIT_HEADER)
                .and_then(|v| v.to_str().ok());
            let scope = granted.thread.clone();
            let mut caller = super::tools::Caller::new(granted, limit);
            caller.origin = Some(issuer.clone());
            caller.tool_exposure = exposure;
            if caller.granted.peer_link {
                caller.question_cursor = h.get("t3-question-cursor").and_then(|value|value.to_str().ok()).map(str::to_owned);
            }
            let (via_proxy, name, proxy_args_owned);
            let a: &Value = if outer_name == "tool_call" {
                via_proxy = true;
                if caller.granted.thread.is_none() {
                    return rpc_error(id, -32602, "tool_call requires an active T3 thread session.");
                }
                let inner_name = outer_args
                    .as_object()
                    .and_then(|obj| obj.get("name"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("");
                if inner_name.is_empty() {
                    return rpc_error(id, -32602, "name is required.");
                }
                if matches!(inner_name, "tool_call" | "tool_search") {
                    return rpc_error(
                        id,
                        -32602,
                        &format!("Cannot invoke '{inner_name}' via tool_call."),
                    );
                }
                let raw_args = outer_args.as_object().and_then(|obj| obj.get("arguments"));
                match raw_args {
                    None => {
                        proxy_args_owned = json!({});
                    }
                    Some(Value::Object(_)) => {
                        proxy_args_owned = raw_args.unwrap().clone();
                    }
                    Some(_) => {
                        return rpc_error(id, -32602, "arguments must be a JSON object.");
                    }
                }
                name = inner_name;
                &proxy_args_owned
            } else {
                via_proxy = false;
                name = outer_name;
                outer_args
            };
            if let Some(scope) = &scope {
                caller.thread =
                    super::on_this_thread(super::tools::thread_caller(&*s, scope)).await;
                // A deleted thread's credential ends with it.
                if caller.thread.is_none() {
                    s.oauth().revoke_thread_credential(&scope.thread_id);
                }
                if caller.thread.is_none()
                    && super::tools::needs_caller(name)
                    && super::tools::callable(&*s, &caller, name).is_ok()
                {
                    let super::tools::Refusal::Failure(code, msg) =
                        super::tools::calling_thread_missing()
                    else {
                        unreachable!()
                    };
                    return body(
                        json!({"jsonrpc":"2.0","id":id,"result":{"_meta":{"website.effect/toolError":{"kind":"failure","tag":"OrchestratorMcpFailure"}},"content":[{"type":"text","text":json!({"_tag":"OrchestratorMcpFailure","code":code,"message":msg}).to_string()}],"isError":true}}),
                    );
                }
            }
            let outcome = match super::tools::callable(&*s, &caller, name)
                .and_then(|()| super::tools::unknown_arguments(name, a))
                .and_then(|()| super::tools::linked_target(&*s, name, a))
            {
                Err(refusal) => Err(refusal),
                Ok(Some(target)) => {
                    super::on_this_thread(super::tools::forward(&s, &caller, name, a, target)).await
                }
                Ok(None) => super::on_this_thread(super::tools::call(&s, &caller, name, a)).await,
            };
            match outcome {
                // A search that loaded tools changes this session's tool list (dynamic `deferred` mode only).
                Ok(v)
                    if name == "tool_search"
                        && exposure != super::tools::ToolExposureMode::DeferredProxy
                        && v["tools"].as_array().is_some_and(|t| !t.is_empty()) =>
                {
                    let result = json!({"content":[{"type":"text","text":v.to_string()}],"structuredContent":v,"isError":false});
                    return events(&[
                        json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":{}}),
                        json!({"jsonrpc":"2.0","id":id,"result":result}),
                    ]);
                }
                // A tool whose answer carries image content gives its whole result.
                Ok(mut v) if v.get(super::tools::html::RAW_RESULT).is_some() => {
                    v[super::tools::html::RAW_RESULT].take()
                }
                Ok(v) => {
                    json!({"content":[{"type":"text","text":v.to_string()}],"structuredContent":v,"isError":false})
                }
                Err(super::tools::Refusal::Rpc(-32602, message)) if via_proxy => {
                    if let Some(schema) =
                        super::tools::enabled_input_schema(&*s, &caller.granted, forge, name)
                    {
                        json!({
                            "content": [{"type": "text", "text": format!("{message}\nExpected inputSchema: {schema}")}],
                            "isError": true
                        })
                    } else {
                        return rpc_error(id, -32602, &message);
                    }
                }
                Err(super::tools::Refusal::Rpc(code, message)) => {
                    return rpc_error(id, code, &message)
                }
                Err(super::tools::Refusal::Text(message)) => {
                    json!({"content":[{"type":"text","text":message}],"isError":true})
                }
                Err(super::tools::Refusal::Tagged(tag, message)) => {
                    #[cfg(feature = "native")]
                    if tag != "cancelled" {
                        if let Some(scope) = &caller.granted.thread {
                            crate::feedback::note_tool_failure(&scope.thread_id, name, tag);
                        }
                    }
                    json!({"_meta":{"website.effect/toolError":{"kind":"failure","tag":tag}},"content":[{"type":"text","text":message}],"isError":true})
                }
                Err(super::tools::Refusal::Failure(code, msg)) => {
                    #[cfg(feature = "native")]
                    if code != "cancelled" {
                        if let Some(scope) = &caller.granted.thread {
                            crate::feedback::note_tool_failure(&scope.thread_id, name, code);
                        }
                    }
                    if super::tools::text_errors(name) {
                        json!({"_meta":{"website.effect/toolError":{"kind":"failure","tag":"OrchestratorMcpFailure"}},"content":[{"type":"text","text":msg}],"isError":true})
                    } else {
                        let tag = if matches!(name, "t3_worktree_handoff" | "t3_worktree_status") {
                            "WorktreeMcpFailure"
                        } else {
                            "OrchestratorMcpFailure"
                        };
                        json!({"_meta":{"website.effect/toolError":{"kind":"failure","tag":tag}},"content":[{"type":"text","text":json!({"_tag":tag,"code":code,"message":msg}).to_string()}],"isError":true})
                    }
                }
            }
        }
        _ => return rpc_error(id, -32601, &format!("Method not found: {operation}")),
    };
    body(json!({"jsonrpc":"2.0","id":id,"result":result}))
    }
    .await;
    with_link_expiry(&mut response, link_expires_ms);
    response
}

/// A peer link's session renews each time it is used; the answer says when it now ends
/// (`t3-link-expires-at`), so the linking environment can keep its record current.
pub(crate) fn with_link_expiry(response: &mut Response, link_expires_ms: Option<i64>) {
    if let Some(value) = link_expires_ms
        .map(crate::auth_service::iso)
        .and_then(|iso| HeaderValue::from_str(&iso).ok())
    {
        response.headers_mut().insert("t3-link-expires-at", value);
    }
}

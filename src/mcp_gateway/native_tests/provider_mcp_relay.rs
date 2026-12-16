//! End-to-end regression for a thread's provider MCP sign-in and the next
//! turn's gateway route.
//!
//! `provider.mcpSignIn.start` and `.complete` run against a local OAuth fixture
//! and store the real gateway grant. The next turn is then prepared with the
//! production `thread_provider_turn_with_mcp` path (real materialized MCP
//! settings and `holds_token`), and the provider configuration it emits is used
//! to call a protected fixture MCP tool through the real HTTP relay. The
//! upstream token never appears in the provider configuration, and signing out
//! rejects the next relay call.

use super::{
    callback_from_auth_url, settings_for_linear, setup_provider_sign_in_fixture,
    spawn_provider_oauth_mock, MockProviderOAuthMode,
};
use crate::rpc_protocol::Reply;
use axum::{
    extract::State as AxumState,
    http::{header, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::{any, get},
    Json, Router,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// The access token `spawn_provider_oauth_mock`'s token endpoint issues, and
/// the one the protected tool fixture requires upstream.
const UPSTREAM_TOKEN: &str = "provider-access-tok";
/// A sensitive header secret stored through the settings service and
/// materialized by `mcp_tools_settings()` for the relay, never for the provider.
const MATERIALIZED_HEADER_SECRET: &str = "materialized-upstream-secret";
/// A configured `Authorization` header that must stay out of provider config.
const CONFIGURED_AUTH_SECRET: &str = "configured-should-not-send";

#[derive(Clone)]
struct ProtectedFixture {
    base: String,
    oauth_base: String,
    hits: Arc<AtomicUsize>,
    seen: Arc<Mutex<Vec<SeenRequest>>>,
}

struct SeenRequest {
    headers: HashMap<String, String>,
    body: String,
}

async fn spawn_protected_tool(oauth_base: &str) -> (ProtectedFixture, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let fixture = ProtectedFixture {
        base: base.clone(),
        oauth_base: oauth_base.to_owned(),
        hits: Arc::new(AtomicUsize::new(0)),
        seen: Arc::new(Mutex::new(Vec::new())),
    };
    let app = Router::new()
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get(
                |AxumState(fixture): AxumState<ProtectedFixture>| async move {
                    Json(json!({
                        "resource": format!("{}/mcp", fixture.base),
                        "authorization_servers": [fixture.oauth_base],
                        "scopes_supported": ["read"]
                    }))
                },
            ),
        )
        .route("/mcp", any(handle_protected))
        .with_state(fixture.clone());
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (fixture, task)
}

async fn handle_protected(
    AxumState(fixture): AxumState<ProtectedFixture>,
    request: axum::extract::Request,
) -> Response {
    let authorization = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    if authorization != format!("Bearer {UPSTREAM_TOKEN}") {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer error=\"invalid_token\"")],
            Json(json!({ "error": "invalid_token" })),
        )
            .into_response();
    }
    let method = request.method().clone();
    let mut seen_headers = HashMap::new();
    for (name, value) in request.headers() {
        if let Ok(value) = value.to_str() {
            seen_headers.insert(name.as_str().to_owned(), value.to_owned());
        }
    }
    let body = axum::body::to_bytes(request.into_body(), 1024 * 1024)
        .await
        .unwrap_or_default();
    let body = String::from_utf8_lossy(&body).into_owned();
    fixture
        .seen
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .push(SeenRequest {
            headers: seen_headers,
            body: body.clone(),
        });
    if method != Method::POST {
        return (
            StatusCode::METHOD_NOT_ALLOWED,
            Json(json!({ "error": "method" })),
        )
            .into_response();
    }
    let request: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
    if request["method"] != "tools/call" || request["params"]["name"] != "protected_ping" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "unexpected_request" })),
        )
            .into_response();
    }
    fixture.hits.fetch_add(1, Ordering::SeqCst);
    (
        StatusCode::OK,
        Json(json!({
            "jsonrpc": "2.0",
            "id": request["id"].clone(),
            "result": {
                "content": [{ "type": "text", "text": "protected-tool-ok" }],
                "isError": false
            }
        })),
    )
        .into_response()
}

#[tokio::test]
async fn provider_mcp_sign_in_routes_next_turn_through_relay_and_sign_out_revokes() {
    let (oauth_base, oauth_task) = spawn_provider_oauth_mock(MockProviderOAuthMode::Normal).await;
    let (fixture, tool_task) = spawn_protected_tool(&oauth_base).await;
    let (_dir, state, provider_thread_id) = setup_provider_sign_in_fixture(true, false).await;

    // The MCP server lives at the protected fixture, with sensitive headers the
    // settings service stores privately and materializes for the host.
    std::fs::write(
        &state.paths.settings,
        serde_json::to_string_pretty(&settings_for_linear(&fixture.base)).unwrap(),
    )
    .unwrap();
    let entry = json!({
        "enabled": true,
        "transport": {
            "type": "http",
            "url": format!("{}/mcp", fixture.base),
            "headers": [
                { "name": "X-Api-Key", "value": MATERIALIZED_HEADER_SECRET, "sensitive": true },
                {
                    "name": "Authorization",
                    "value": format!("Bearer {CONFIGURED_AUTH_SECRET}"),
                    "sensitive": true
                }
            ]
        }
    });
    state
        .settings
        .update_mcp_server(None, "linear", Some(&entry))
        .unwrap();
    let disk = std::fs::read_to_string(&state.paths.settings).unwrap();
    assert!(!disk.contains(MATERIALIZED_HEADER_SECRET));
    assert!(!disk.contains(CONFIGURED_AUTH_SECRET));
    let materialized = state.settings.mcp_tools_settings().unwrap();
    let materialized_headers = materialized["mcpServers"]["linear"]["transport"]["headers"]
        .as_array()
        .unwrap();
    assert!(materialized_headers.iter().any(|header| {
        header["name"] == "X-Api-Key" && header["value"] == MATERIALIZED_HEADER_SECRET
    }));
    assert!(materialized_headers.iter().any(|header| {
        header["name"] == "Authorization"
            && header["value"] == format!("Bearer {CONFIGURED_AUTH_SECRET}")
    }));

    // The thread's own provider.mcpSignIn RPCs run the real gateway OAuth flow
    // against the local fixture, storing the grant without any manual insert.
    let Reply::Success(started) = crate::mcp_gateway::dispatch_rpc(
        &state,
        "provider.mcpSignIn.start",
        &json!({
            "threadId": "t-signin",
            "providerThreadId": provider_thread_id,
            "server": "linear"
        }),
    )
    .await
    .unwrap() else {
        panic!("provider.mcpSignIn.start should succeed");
    };
    let (oauth_state, redirect_uri) =
        callback_from_auth_url(started["authorizationUrl"].as_str().unwrap());
    let Reply::Success(completed) = crate::mcp_gateway::dispatch_rpc(
        &state,
        "provider.mcpSignIn.complete",
        &json!({
            "threadId": "t-signin",
            "providerThreadId": provider_thread_id,
            "server": "linear",
            "callbackUrl": format!("{redirect_uri}?code=provider-code-1&state={oauth_state}")
        }),
    )
    .await
    .unwrap() else {
        panic!("provider.mcpSignIn.complete should succeed");
    };
    assert!(completed["signedInAt"]
        .as_str()
        .is_some_and(|signed| !signed.is_empty()));
    assert!(state
        .mcp_gateway
        .holds_token("linear", &materialized["mcpServers"]["linear"]["transport"]));

    // Serve the real relay routes on HTTP so the emitted provider URL is live.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let endpoint = format!("http://{addr}/mcp");
    let _ = state.mcp_endpoint.set(endpoint.clone());
    let app = crate::server::router(state.clone());
    let app_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // The next turn's provider configuration is built by production code from
    // the materialized settings and the gateway's own sign-in state.
    let effective_settings = state.settings.internal().unwrap();
    let tools = state.settings.mcp_tools_settings().unwrap();
    let holds = |name: &str, transport: &Value| state.mcp_gateway.holds_token(name, transport);
    let (turn, _env) = {
        let store = state.store.read().await;
        crate::provider_state::thread_provider_turn_with_mcp(
            &effective_settings,
            &crate::model_manifest::BUNDLED,
            &store,
            "t-signin",
            &state.oauth,
            Some(&endpoint),
            Some(crate::provider_state::ProviderMcpRoute {
                tools: &tools,
                holds_token: &holds,
            }),
        )
        .unwrap()
        .expect("the thread should prepare a provider turn")
    };

    let provider_config = serde_json::to_string(&turn).unwrap();
    assert!(
        !provider_config.contains(UPSTREAM_TOKEN),
        "provider configuration must not carry the upstream access token"
    );
    assert!(
        !provider_config.contains(MATERIALIZED_HEADER_SECRET),
        "provider configuration must not carry configured server secrets"
    );
    assert!(
        !provider_config.contains(CONFIGURED_AUTH_SECRET),
        "provider configuration must not carry the configured Authorization header"
    );

    let linear = turn
        .mcp_servers
        .iter()
        .find(|server| server.name == "linear")
        .expect("the signed-in server should be emitted to the provider");
    assert!(linear.is_routed(&endpoint));
    assert_eq!(linear.transport["url"], format!("{endpoint}/up/linear"));
    assert!(linear.transport.get("oauth").is_none());
    let route_headers = linear.transport["headers"].as_array().unwrap();
    assert_eq!(route_headers.len(), 1);
    assert_eq!(route_headers[0]["name"], "Authorization");
    let authorization = route_headers[0]["value"].as_str().unwrap();
    let session_bearer = authorization
        .strip_prefix("Bearer ")
        .expect("the route carries the provider session's bearer");
    assert_ne!(session_bearer, UPSTREAM_TOKEN);
    assert_ne!(authorization, format!("Bearer {CONFIGURED_AUTH_SECRET}"));
    let t3_mcp = turn.mcp.as_ref().expect("T3's MCP server is emitted too");
    assert_eq!(t3_mcp.url, endpoint);
    assert_eq!(t3_mcp.authorization, authorization);

    // Call the protected fixture tool through the emitted route with the
    // session's own authorization header, through the real HTTP relay.
    let client = reqwest::Client::new();
    let tool_request = json!({
        "jsonrpc": "2.0",
        "id": 7,
        "method": "tools/call",
        "params": { "name": "protected_ping", "arguments": {} }
    });
    let response = client
        .post(linear.transport["url"].as_str().unwrap())
        .header(header::AUTHORIZATION, authorization)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json")
        .json(&tool_request)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["jsonrpc"], "2.0");
    assert_eq!(body["id"], 7);
    assert_eq!(body["result"]["content"][0]["text"], "protected-tool-ok");
    assert_eq!(fixture.hits.load(Ordering::SeqCst), 1);
    {
        let seen = fixture.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        let expected_upstream = format!("Bearer {UPSTREAM_TOKEN}");
        assert_eq!(
            seen[0].headers.get("authorization").map(String::as_str),
            Some(expected_upstream.as_str())
        );
        assert_eq!(
            seen[0].headers.get("x-api-key").map(String::as_str),
            Some(MATERIALIZED_HEADER_SECRET)
        );
        assert!(seen[0].body.contains("protected_ping"));
    }

    // After the turn's own route succeeded, a Codex sign-in resume composes
    // the same launch: resolve gives the unloaded thread the turn's
    // materialized MCP route configuration, with the same credential and route
    // (nothing replaced). The gateway completion detached the idle session, so
    // model it live again, as a thread whose turn is live would be.
    {
        let mut store = state.store.write().await;
        store
            .threads
            .get_mut("t-signin")
            .unwrap()
            .provider
            .session_detached_at = None;
    }
    let session = crate::provider_mcp_sign_in::resolve(&state, "t-signin", &provider_thread_id)
        .await
        .expect("the live session resolves");
    let resumed = session.resume.expect("Codex gets the thread's own launch");
    assert_eq!(resumed.provider.instance_id, turn.instance_id);
    assert_eq!(resumed.provider.resume, turn.resume);
    assert_eq!(resumed.provider.mcp_servers, turn.mcp_servers);
    assert_eq!(resumed.provider.mcp_fingerprint, turn.mcp_fingerprint);
    assert_eq!(resumed.provider.mcp, turn.mcp);
    assert!(!resumed.provider.mcp_fingerprint.is_empty());

    // Signing out revokes the grant, so the next relay call is rejected before
    // anything reaches the upstream fixture.
    let Reply::Success(signed_out) = crate::mcp_gateway::dispatch_rpc(
        &state,
        "mcpGateway.signOut",
        &json!({ "server": "linear" }),
    )
    .await
    .unwrap() else {
        panic!("mcpGateway.signOut should succeed");
    };
    assert_eq!(signed_out, Value::Null);
    assert!(!state
        .mcp_gateway
        .holds_token("linear", &tools["mcpServers"]["linear"]["transport"]));
    let rejected = client
        .post(linear.transport["url"].as_str().unwrap())
        .header(header::AUTHORIZATION, authorization)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json")
        .json(&tool_request)
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
    let rejected_body: Value = rejected.json().await.unwrap();
    assert_eq!(rejected_body["error"], "mcp_sign_in_required");
    assert_eq!(fixture.hits.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.seen.lock().unwrap().len(), 1);

    app_task.abort();
    tool_task.abort();
    oauth_task.abort();
}

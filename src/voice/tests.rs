use crate::{auth_service::AuthService, router, voice::INCLUDE_V0115_VOICE_FIELDS, AppState};
use axum::{
    body::{to_bytes, Body},
    http::{header, Method, Request, StatusCode},
    routing::{get, post},
    Json, Router,
};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tempfile::tempdir;
use tower::ServiceExt;

const TEST_BOOTSTRAP: &str = "voice-test-owner-secret";

async fn test_state(dir: &Path) -> Arc<AppState> {
    AppState::with_auth(dir, vec![], AuthService::with_bootstrap(TEST_BOOTSTRAP))
        .await
        .unwrap()
}

async fn mint_token(state: &AppState, scopes: &[&str]) -> String {
    let (_, owner_token) = state
        .auth
        .browser_session(TEST_BOOTSTRAP, None)
        .expect("owner browser session");
    let owner = state.auth.principal(&owner_token).expect("owner principal");
    let pairing = state
        .auth
        .pair(&owner, &json!({ "label": "voice-test", "scopes": scopes }))
        .expect("pair");
    let code = pairing["credential"].as_str().expect("credential");
    let exchanged = state.auth.exchange(code, None).expect("exchange");
    exchanged["access_token"]
        .as_str()
        .expect("access_token")
        .to_owned()
}

async fn send_req(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let req = if let Some(json_body) = body {
        builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json_body.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap()
        .to_vec();
    (status, headers, bytes)
}

fn mp3_frame(marker: u8) -> Vec<u8> {
    // Valid MPEG-1 Layer III 64 kbps 44.1 kHz frame (208 bytes, 1152/44100 s).
    let mut frame = vec![0u8; 208];
    frame[0] = 0xff;
    frame[1] = 0xfb;
    frame[2] = 0x50;
    frame[3] = marker;
    frame
}

#[tokio::test]
async fn v0115_voice_fields_are_included() {
    const { assert!(INCLUDE_V0115_VOICE_FIELDS) };
    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;
    let app = router(state.clone());
    let token = mint_token(&state, &["orchestration:operate", "settings:write"]).await;

    // Store an ElevenLabs key and verify it persists and appears in GET /api/voice/cloud/keys.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/elevenlabs/key",
        Some(&token),
        Some(json!({ "key": "el-secret-key" })),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(state.voice.elevenlabs_configured().unwrap());

    let (status, _, body) = send_req(
        &app,
        Method::GET,
        "/api/voice/cloud/keys",
        Some(&token),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let keys: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        keys,
        json!({"openai":false,"xai":false,"openrouter":false,"elevenlabs":true})
    );

    // GET /api/voice/status includes modelLoadState in v0.1.15.
    let (status, _, body) =
        send_req(&app, Method::GET, "/api/voice/status", Some(&token), None).await;
    assert_eq!(status, StatusCode::OK);
    let st: Value = serde_json::from_slice(&body).unwrap();
    assert!(st.get("modelLoadState").is_some());
}

#[tokio::test]
async fn elevenlabs_key_storage_persists_clears_and_enforces_scopes() {
    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;
    let app = router(state.clone());
    let operate_only = mint_token(&state, &["orchestration:operate"]).await;
    let settings_only = mint_token(&state, &["settings:write"]).await;
    let with_providers = mint_token(&state, &["settings:write", "providers:manage"]).await;

    // Without settings:write -> 403.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/elevenlabs/key",
        Some(&operate_only),
        Some(json!({ "key": "el-key" })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Invalid URI-like key string -> 400.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/elevenlabs/key",
        Some(&settings_only),
        Some(json!({ "key": "op://Work/Voice/key" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // SecretReference without providers:manage -> 403 naming providers:manage.
    let reference = json!({ "provider": "work", "reference": "op://Work/Voice/key" });
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/elevenlabs/key",
        Some(&settings_only),
        Some(json!({ "key": reference })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let err: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(err["requiredPermission"], "providers:manage");

    // SecretReference with providers:manage -> 204 and persists across restart.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/elevenlabs/key",
        Some(&with_providers),
        Some(json!({ "key": reference })),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let restarted = AppState::new(dir.path(), vec![]).await.unwrap();
    assert!(restarted.voice.elevenlabs_configured().unwrap());

    // Literal key overwrites ref and persists across restart.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/elevenlabs/key",
        Some(&settings_only),
        Some(json!({ "key": "  el-literal-123  " })),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let restarted = AppState::new(dir.path(), vec![]).await.unwrap();
    assert_eq!(
        restarted.settings.get_speech_key("elevenlabs").unwrap(),
        json!("el-literal-123")
    );

    // Clearing with null removes it across restart.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/elevenlabs/key",
        Some(&settings_only),
        Some(json!({ "key": null })),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let restarted = AppState::new(dir.path(), vec![]).await.unwrap();
    assert!(!restarted.voice.elevenlabs_configured().unwrap());
}

#[tokio::test]
async fn unload_model_enforces_scope_and_validation() {
    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;
    let app = router(state.clone());
    let operate_only = mint_token(&state, &["orchestration:operate"]).await;
    let settings_only = mint_token(&state, &["settings:write"]).await;

    // Anonymous -> 401.
    let (status, _, _) = send_req(&app, Method::POST, "/api/voice/models/unload", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Operate only -> 403.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/models/unload",
        Some(&operate_only),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let err: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(err["requiredPermission"], "settings:write");

    // Non-empty body -> 400.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/models/unload",
        Some(&settings_only),
        Some(json!({ "extra": true })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let err: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(err["code"], "invalid_request");
    assert_eq!(err["reason"], "invalid_command");

    // Valid empty POST -> 204.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/models/unload",
        Some(&settings_only),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(body.is_empty());
}

#[tokio::test]
async fn openrouter_oauth_pkce_callback_and_code_flows() {
    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;

    // Start local mock OpenRouter token exchange server.
    let exchange_calls = Arc::new(AtomicUsize::new(0));
    let last_body: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let calls_ref = exchange_calls.clone();
    let body_ref = last_body.clone();
    let mock_router = Router::new().route(
        "/api/v1/auth/keys",
        post(move |Json(payload): Json<Value>| {
            let calls_ref = calls_ref.clone();
            let body_ref = body_ref.clone();
            async move {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                *body_ref.lock().unwrap() = Some(payload.clone());
                match payload["code"].as_str() {
                    Some("good-code") => {
                        (StatusCode::OK, Json(json!({ "key": "sk-or-v1-signed" })))
                    }
                    Some("bad-code") => (
                        StatusCode::FORBIDDEN,
                        Json(json!({ "error": "invalid code" })),
                    ),
                    _ => (
                        StatusCode::BAD_GATEWAY,
                        Json(json!({ "error": "upstream down" })),
                    ),
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_server =
        tokio::spawn(async move { axum::serve(listener, mock_router).await.unwrap() });
    let mock_base = format!("http://{mock_addr}");
    state
        .voice
        .set_cloud_endpoints(&mock_base, &mock_base, &mock_base);

    let app = router(state.clone());
    let operate_only = mint_token(&state, &["orchestration:operate"]).await;
    let settings = mint_token(&state, &["settings:write", "orchestration:operate"]).await;

    // Scope enforcement on sign-in endpoints.
    for path in [
        "/api/voice/cloud/openrouter/sign-in",
        "/api/voice/cloud/openrouter/sign-in/code",
        "/api/voice/cloud/openrouter/sign-in/status",
    ] {
        let (status, _, _) = send_req(
            &app,
            Method::POST,
            path,
            Some(&operate_only),
            Some(json!({})),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "{path} must require settings:write"
        );
    }

    // Callback URL validation rejects unsafe URLs.
    for bad_url in [
        "http://example.com/api/voice/cloud/openrouter/callback",
        "http://127.0.0.1:7243/api/voice/cloud/openrouter/callback",
        "https://user:pass@example.com/api/voice/cloud/openrouter/callback",
        "https://example.com/other/path",
        "not-a-url",
    ] {
        let (status, _, _) = send_req(
            &app,
            Method::POST,
            "/api/voice/cloud/openrouter/sign-in",
            Some(&settings),
            Some(json!({ "callbackUrl": bad_url })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "must reject {bad_url}");
    }

    // 1. Callback flow (localhost HTTP callback allowed).
    let cb = "http://localhost:7243/api/voice/cloud/openrouter/callback";
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/openrouter/sign-in",
        Some(&settings),
        Some(json!({ "callbackUrl": cb })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let started: Value = serde_json::from_slice(&body).unwrap();
    let auth_url = url::Url::parse(started["authorizationUrl"].as_str().unwrap()).unwrap();
    let sign_in_state = started["state"].as_str().unwrap().to_owned();
    let query: std::collections::HashMap<_, _> = auth_url.query_pairs().into_owned().collect();
    assert_eq!(query.get("callback_url").map(String::as_str), Some(cb));
    assert_eq!(
        query.get("code_challenge_method").map(String::as_str),
        Some("S256")
    );
    assert_eq!(
        query.get("state").map(String::as_str),
        Some(sign_in_state.as_str())
    );
    assert!(query.get("key_label").unwrap().starts_with("T3 Code ("));
    let challenge = query.get("code_challenge").unwrap().clone();

    // Status is pending.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/openrouter/sign-in/status",
        Some(&settings),
        Some(json!({ "state": sign_in_state })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "status": "pending" })
    );

    // Public unauthenticated GET callback completes sign-in!
    let (status, headers, body) = send_req(
        &app,
        Method::GET,
        &format!("/api/voice/cloud/openrouter/callback?state={sign_in_state}&code=good-code"),
        None, // NO auth header!
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get(header::CACHE_CONTROL).unwrap(), "no-store");
    assert_eq!(headers.get("referrer-policy").unwrap(), "no-referrer");
    assert_eq!(headers.get("x-content-type-options").unwrap(), "nosniff");
    assert!(headers
        .get("content-security-policy")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("frame-ancestors 'none'"));
    let html = String::from_utf8(body).unwrap();
    assert!(html.contains("Signed in to OpenRouter"));

    // Verify PKCE verifier matches S256 challenge and key was saved.
    let exchanged = last_body.lock().unwrap().clone().unwrap();
    let verifier = exchanged["code_verifier"].as_str().unwrap();
    assert_eq!(
        URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes())),
        challenge
    );
    assert_eq!(state.voice.cloud_keys().await.unwrap()["openrouter"], true);

    // Status is signed-in.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/openrouter/sign-in/status",
        Some(&settings),
        Some(json!({ "state": sign_in_state })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "status": "signed-in" })
    );

    // Replaying the same state is rejected (400 HTML), does NOT hit upstream again,
    // and does NOT overwrite the signed-in status!
    let (status, _, body) = send_req(
        &app,
        Method::GET,
        &format!("/api/voice/cloud/openrouter/callback?state={sign_in_state}&code=good-code"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8(body).unwrap().contains("expired"));
    assert_eq!(exchange_calls.load(Ordering::SeqCst), 1);

    let (_, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/openrouter/sign-in/status",
        Some(&settings),
        Some(json!({ "state": sign_in_state })),
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "status": "signed-in" })
    );

    // Callback without state/code -> 400 HTML.
    let (status, _, body) = send_req(
        &app,
        Method::GET,
        "/api/voice/cloud/openrouter/callback",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8(body)
        .unwrap()
        .contains("OpenRouter sign-in didn’t finish"));

    // 2. Pasted-code flow (callbackUrl: null) with rejected code -> 422.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/openrouter/sign-in",
        Some(&settings),
        Some(json!({ "callbackUrl": null })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let pasted: Value = serde_json::from_slice(&body).unwrap();
    let pasted_url = url::Url::parse(pasted["authorizationUrl"].as_str().unwrap()).unwrap();
    assert!(!pasted_url.query_pairs().any(|(k, _)| k == "callback_url"));
    let pasted_state = pasted["state"].as_str().unwrap();

    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/openrouter/sign-in/code",
        Some(&settings),
        Some(json!({ "state": pasted_state, "code": "bad-code" })),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "_tag": "OpenRouterSignInError", "reason": "rejected" })
    );

    let (_, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/openrouter/sign-in/status",
        Some(&settings),
        Some(json!({ "state": pasted_state })),
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "status": "rejected" })
    );

    // Unknown state status -> expired; finish unknown state -> 422 expired.
    let (_, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/openrouter/sign-in/status",
        Some(&settings),
        Some(json!({ "state": "never-started" })),
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "status": "expired" })
    );
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/openrouter/sign-in/code",
        Some(&settings),
        Some(json!({ "state": "never-started", "code": "abc" })),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "_tag": "OpenRouterSignInError", "reason": "expired" })
    );

    mock_server.abort();
}

#[tokio::test]
async fn local_synthesis_catalog_lifecycle_scopes_and_host_path_stripping() {
    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;
    let app = router(state.clone());

    let operate = mint_token(&state, &["orchestration:operate"]).await;
    let settings = mint_token(&state, &["settings:write"]).await;
    let settings_and_fs = mint_token(&state, &["settings:write", "filesystem:read"]).await;
    let all_scopes = mint_token(
        &state,
        &["orchestration:operate", "settings:write", "filesystem:read"],
    )
    .await;

    // GET local models needs orchestration:operate.
    let (status, _, _) = send_req(
        &app,
        Method::GET,
        "/api/voice/synthesis/local/models",
        Some(&settings),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _, body) = send_req(
        &app,
        Method::GET,
        "/api/voice/synthesis/local/models",
        Some(&operate),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let catalog: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(catalog["defaultModel"], "kokoro-82m");
    assert_eq!(catalog["apiKeyProvider"], Value::Null);
    assert_eq!(catalog["wordTimingModel"]["state"], "downloadable");
    assert!(catalog["models"].as_array().unwrap().len() >= 10);

    // POST prepare needs orchestration:operate and returns 204.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/prepare",
        Some(&settings),
        Some(json!({ "model": "" })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/prepare",
        Some(&operate),
        Some(json!({ "model": "" })),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // POST download needs settings:write, installs model and word-timing, rejects unknown.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/download",
        Some(&operate),
        Some(json!({ "modelId": "supertonic-3" })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/download",
        Some(&settings),
        Some(json!({ "modelId": "does-not-exist" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/download",
        Some(&settings),
        Some(json!({ "modelId": "word-timing" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["wordTimingModel"]["state"],
        "installed"
    );

    // Cancel returns catalog cleanly.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/cancel",
        Some(&settings),
        Some(json!({ "modelId": "supertonic-3" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Link requires BOTH settings:write AND filesystem:read.
    let model_dir = dir.path().join("linked-models");
    std::fs::create_dir_all(&model_dir).unwrap();
    let model_file = model_dir.join("kokoro-82m-q8_0.gguf");
    std::fs::write(&model_file, b"gguf").unwrap();

    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/link",
        Some(&settings),
        Some(json!({ "path": model_dir.to_str().unwrap() })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["requiredPermission"],
        "filesystem:read"
    );

    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/link",
        Some(&settings_and_fs),
        Some(json!({ "path": model_dir.to_str().unwrap() })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let linked_catalog: Value = serde_json::from_slice(&body).unwrap();
    let kokoro = linked_catalog["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "kokoro-82m")
        .unwrap();
    assert_eq!(kokoro["install"]["state"], "installed");
    assert_eq!(
        kokoro["install"]["linkedFrom"],
        model_file.canonicalize().unwrap().to_str().unwrap()
    );

    // Caller WITHOUT filesystem:read does NOT see linkedFrom!
    let (status, _, body) = send_req(
        &app,
        Method::GET,
        "/api/voice/synthesis/local/models",
        Some(&operate),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(!String::from_utf8(body).unwrap().contains("linked-models"));

    // Caller WITH filesystem:read DOES see linkedFrom.
    let (status, _, body) = send_req(
        &app,
        Method::GET,
        "/api/voice/synthesis/local/models",
        Some(&all_scopes),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(String::from_utf8(body).unwrap().contains("linked-models"));

    // Remove uninstalls kokoro-82m.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/remove",
        Some(&settings),
        Some(json!({ "modelId": "kokoro-82m" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let after_remove: Value = serde_json::from_slice(&body).unwrap();
    let kokoro = after_remove["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "kokoro-82m")
        .unwrap();
    assert_eq!(kokoro["install"]["state"], "downloadable");
}

#[tokio::test]
async fn cloud_synthesis_catalog_stream_timings_audio_and_math() {
    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;

    // Local mock server simulating ElevenLabs, xAI, and OpenRouter synthesis APIs.
    type RecordedHeaders = Arc<Mutex<Vec<(String, Option<String>, Option<String>)>>>;
    let seen_headers: RecordedHeaders = Arc::new(Mutex::new(Vec::new()));
    let hdrs_models = seen_headers.clone();
    let hdrs_tts = seen_headers.clone();
    let mock_router = Router::new()
        .route(
            "/v1/models",
            get(move |headers: axum::http::HeaderMap| {
                let hdrs = hdrs_models.clone();
                async move {
                    hdrs.lock().unwrap().push((
                        "/v1/models".into(),
                        headers
                            .get("xi-api-key")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned),
                        headers
                            .get(header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned),
                    ));
                    Json(json!([
                        { "model_id": "eleven_multilingual_v2", "name": "Multilingual v2", "can_do_text_to_speech": true },
                        { "model_id": "eleven_sts", "name": "STS", "can_do_text_to_speech": false }
                    ]))
                }
            }),
        )
        .route(
            "/v2/voices",
            get(|| async {
                Json(json!({ "voices": [{ "voice_id": "voice-123", "name": "Rachel" }] }))
            }),
        )
        .route(
            "/v1/text-to-speech/:voice/stream/with-timestamps",
            post(move |headers: axum::http::HeaderMap, Json(payload): Json<Value>| {
                let hdrs = hdrs_tts.clone();
                async move {
                    hdrs.lock().unwrap().push((
                        "elevenlabs-tts".into(),
                        headers
                            .get("xi-api-key")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned),
                        headers
                            .get(header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned),
                    ));
                    let text = payload["text"].as_str().unwrap_or("");
                    if text == "TRIGGER_RATE_LIMIT" {
                        return (StatusCode::TOO_MANY_REQUESTS, "rate limited").into_response();
                    }
                    let chars: Vec<String> = text.chars().map(|c| c.to_string()).collect();
                    let starts: Vec<f64> = (0..chars.len()).map(|i| i as f64 * 0.01).collect();
                    let ends: Vec<f64> = (0..chars.len()).map(|i| (i + 1) as f64 * 0.01).collect();
                    let mut audio = Vec::new();
                    audio.extend(mp3_frame(0));
                    audio.extend(mp3_frame(1));
                    audio.extend(mp3_frame(2));
                    let line1 = json!({
                        "audio_base64": null,
                        "alignment": {
                            "characters": chars,
                            "character_start_times_seconds": starts,
                            "character_end_times_seconds": ends,
                        }
                    });
                    let line2 = json!({
                        "audio_base64": STANDARD.encode(&audio),
                        "alignment": null,
                    });
                    (StatusCode::OK, format!("{line1}\n{line2}\n")).into_response()
                }
            }),
        )
        .route(
            "/api/v1/models",
            get(|| async {
                Json(json!({
                    "data": [
                        { "id": "google/gemini-tts", "name": "Gemini TTS", "supported_voices": ["reader"] },
                        { "id": "qwen/qwen-audio-3.0-tts-flash", "name": "Qwen TTS", "supported_voices": ["Cherry"] }
                    ]
                }))
            }),
        )
        .route(
            "/v1/tts/voices",
            get(|| async { Json(json!({ "voices": [{ "voice_id": "eve" }] })) }),
        )
        .route(
            "/v1/tts",
            post(|| async {
                let mut audio = Vec::new();
                audio.extend(mp3_frame(10));
                audio.extend(mp3_frame(11));
                ([(header::CONTENT_TYPE, "audio/mpeg")], audio)
            }),
        );
    use axum::response::IntoResponse;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_server =
        tokio::spawn(async move { axum::serve(listener, mock_router).await.unwrap() });
    let mock_base = format!("http://{mock_addr}");
    state
        .voice
        .set_cloud_endpoints(&mock_base, &mock_base, &mock_base);

    let app = router(state.clone());
    let token = mint_token(&state, &["orchestration:operate", "settings:write"]).await;

    // Invalid synthesis provider -> 400.
    let (status, _, _) = send_req(
        &app,
        Method::GET,
        "/api/voice/synthesis/openai/models",
        Some(&token),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Missing key on xAI: GET models returns 200 with error string; POST stream returns 422.
    let (status, _, body) = send_req(
        &app,
        Method::GET,
        "/api/voice/synthesis/xai/models",
        Some(&token),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let xai_err_cat: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(xai_err_cat["models"], json!([]));
    assert!(xai_err_cat["error"].as_str().unwrap().contains("Add your"));
    assert!(xai_err_cat.get("wordTimingModel").is_some());

    let req_body = json!({
        "text": "Hello world.",
        "model": "",
        "voice": "",
        "speed": 1.0,
        "language": "en"
    });
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/xai/stream",
        Some(&token),
        Some(req_body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let err: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        err,
        json!({ "_tag": "SpeechSynthesisError", "provider": "xai", "reason": "missing-key" })
    );
    assert!(err.get("cause").is_none());

    // Oversized text -> 400.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/xai/stream",
        Some(&token),
        Some(json!({
            "text": "a".repeat(32_001),
            "model": "",
            "voice": "",
            "speed": 1.0,
            "language": "en"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // OpenRouter synthesis catalog (public, chooses qwen default, includes wordTimingModel).
    let (status, _, body) = send_req(
        &app,
        Method::GET,
        "/api/voice/synthesis/openrouter/models",
        Some(&token),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let or_cat: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(or_cat["defaultModel"], "qwen/qwen-audio-3.0-tts-flash");
    assert_eq!(or_cat["models"].as_array().unwrap().len(), 2);
    assert!(or_cat.get("wordTimingModel").is_some());

    // Save ElevenLabs key, fetch catalog, verify xi-api-key only (no Authorization),
    // wordTimings = "provider", and NO wordTimingModel.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/elevenlabs/key",
        Some(&token),
        Some(json!({ "key": "el-api-key" })),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, _, body) = send_req(
        &app,
        Method::GET,
        "/api/voice/synthesis/elevenlabs/models",
        Some(&token),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let el_cat: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(el_cat["wordTimings"], "provider");
    assert!(el_cat.get("wordTimingModel").is_none());
    assert_eq!(el_cat["models"].as_array().unwrap().len(), 1);
    assert_eq!(el_cat["models"][0]["id"], "eleven_multilingual_v2");
    assert_eq!(el_cat["models"][0]["voiceNames"]["voice-123"], "Rachel");

    // Start ElevenLabs synthesis stream -> returns token, timings have words & duration,
    // public audio route serves MP3 and supports `at` seeking!
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/elevenlabs/stream",
        Some(&token),
        Some(req_body),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let stream_token = serde_json::from_slice::<Value>(&body).unwrap()["token"]
        .as_str()
        .unwrap()
        .to_owned();

    // Check ElevenLabs sent xi-api-key and never Authorization.
    for (_, xi_key, auth) in seen_headers.lock().unwrap().iter() {
        assert_eq!(xi_key.as_deref(), Some("el-api-key"));
        assert!(auth.is_none());
    }

    // Read audio via public /api/voice/synthesis/audio (no auth header needed!).
    let (status, headers, audio_bytes) = send_req(
        &app,
        Method::GET,
        &format!("/api/voice/synthesis/audio?token={stream_token}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get(header::CONTENT_TYPE).unwrap(), "audio/mpeg");
    assert_eq!(
        headers.get(header::CACHE_CONTROL).unwrap(),
        "no-store, no-transform"
    );
    assert_eq!(audio_bytes.len(), 208 * 3);

    // Seek with `at` into second frame.
    let frame_s = 1152.0 / 44100.0;
    let (status, _, sought) = send_req(
        &app,
        Method::GET,
        &format!(
            "/api/voice/synthesis/audio?token={stream_token}&at={}",
            frame_s * 1.5
        ),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(sought.len(), 208 * 2);
    assert_eq!(sought[3], 1);

    // Unknown audio token -> 404.
    let (status, _, _) = send_req(
        &app,
        Method::GET,
        "/api/voice/synthesis/audio?token=unknown",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Poll timings -> words + done + durationSeconds.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/timings",
        Some(&token),
        Some(json!({ "token": stream_token, "after": 0 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let timings: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(timings["done"], true);
    let words = timings["words"].as_array().unwrap();
    assert_eq!(words.len(), 2);
    assert_eq!(words[0]["start"], 0);
    assert_eq!(words[0]["end"], 5);
    assert_eq!(words[1]["start"], 6);
    assert_eq!(words[1]["end"], 12);
    assert!((timings["durationSeconds"].as_f64().unwrap() - 3.0 * frame_s).abs() < 1e-6);

    // Unknown timings token -> finished immediately with empty words.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/timings",
        Some(&token),
        Some(json!({ "token": "missing-token", "after": 0 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "words": [], "done": true })
    );

    // Upstream 429 maps to 422 rate-limit without leaking body.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/elevenlabs/stream",
        Some(&token),
        Some(json!({
            "text": "TRIGGER_RATE_LIMIT",
            "model": "",
            "voice": "",
            "speed": 1.0,
            "language": "en"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "_tag": "SpeechSynthesisError", "provider": "elevenlabs", "reason": "rate-limit" })
    );

    // POST /api/voice/synthesis/math.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/math",
        Some(&token),
        Some(json!({
            "formulas": [
                { "tex": "E = mc^2", "display": true },
                { "tex": "x^2", "display": false }
            ],
            "language": "en-US"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "words": [null, null] })
    );

    // Math validation error -> 400.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/math",
        Some(&token),
        Some(json!({ "formulas": [], "language": "x" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    mock_server.abort();
}

#[tokio::test]
async fn round1_regression_fail_closed_fs_and_malformed_queries() {
    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;
    let model_dir = dir.path().join("secret-host-models");
    std::fs::create_dir_all(&model_dir).unwrap();
    let model_file = model_dir.join("kokoro-82m-q8_0.gguf");
    std::fs::write(&model_file, b"gguf").unwrap();

    // Link directly via service so `linkedFrom` is populated.
    state
        .voice
        .link_synthesis_local(&json!({ "path": model_dir.to_str().unwrap() }))
        .await
        .unwrap();

    // Mounting `provider_http::routes()` without credentials must FAIL CLOSED and strip `linkedFrom`.
    let raw_app = crate::provider_http::routes().with_state(state.clone());
    let (status, _, body) = send_req(
        &raw_app,
        Method::GET,
        "/api/voice/synthesis/local/models",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(!String::from_utf8(body)
        .unwrap()
        .contains("secret-host-models"));

    // Malformed / non-UTF-8 query strings on public routes return 400 HTML+headers and 404.
    let app = router(state.clone());
    let (status, headers, body) = send_req(
        &app,
        Method::GET,
        "/api/voice/cloud/openrouter/callback?state=%ff&code=abc",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(headers.get(header::CACHE_CONTROL).unwrap(), "no-store");
    assert_eq!(headers.get("referrer-policy").unwrap(), "no-referrer");
    assert_eq!(headers.get("x-content-type-options").unwrap(), "nosniff");
    assert!(headers
        .get("content-security-policy")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("frame-ancestors 'none'"));
    assert!(String::from_utf8(body)
        .unwrap()
        .contains("OpenRouter sign-in didn’t finish"));

    let (status, _, _) = send_req(
        &app,
        Method::GET,
        "/api/voice/synthesis/audio?token=%ff",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn round1_regression_kitten2_catalog_and_link_precedence_canonicalization_depth() {
    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;
    let app = router(state.clone());
    let token = mint_token(
        &state,
        &["orchestration:operate", "settings:write", "filesystem:read"],
    )
    .await;

    // 1. Verify full 123 Kitten TTS 2 voices and camelCase display names.
    let (status, _, body) = send_req(
        &app,
        Method::GET,
        "/api/voice/synthesis/local/models",
        Some(&token),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let catalog: Value = serde_json::from_slice(&body).unwrap();
    let kitten2 = catalog["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "kitten-tts-2")
        .unwrap();
    assert_eq!(kitten2["voices"].as_array().unwrap().len(), 123);
    assert_eq!(
        kitten2["voiceNames"]["AirportAnnouncer"],
        "Airport Announcer"
    );
    assert_eq!(
        kitten2["voiceNames"]["WeatherPresenterCheerful"],
        "Weather Presenter Cheerful"
    );
    assert!(kitten2["voiceNames"].get("Bella").is_none());

    // 2. Verify `qwen3-tts-1.7b-base.gguf` links to `qwen3-tts-1.7b-base` (not `qwen3-tts-1.7b`),
    //    and path with `..` + edge whitespace is canonicalized in `linkedFrom`.
    let sub = dir.path().join("a").join("b");
    std::fs::create_dir_all(&sub).unwrap();
    let base_file = sub.join("qwen3-tts-1.7b-base.gguf");
    std::fs::write(&base_file, b"gguf").unwrap();
    let canonical_base = std::fs::canonicalize(&base_file).unwrap();

    let raw_with_dots = format!("  {}/../b  ", sub.display());
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/link",
        Some(&token),
        Some(json!({ "path": raw_with_dots })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let linked: Value = serde_json::from_slice(&body).unwrap();
    let qwen_custom = linked["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "qwen3-tts-1.7b")
        .unwrap();
    let qwen_base = linked["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "qwen3-tts-1.7b-base")
        .unwrap();
    assert_eq!(qwen_custom["install"]["state"], "downloadable");
    assert_eq!(qwen_base["install"]["state"], "installed");
    assert_eq!(
        qwen_base["install"]["linkedFrom"],
        canonical_base.to_str().unwrap()
    );

    // 3. Depth bound: depth 5 is discovered, depth 6 is ignored.
    let deep_root = dir.path().join("deep");
    let depth5 = deep_root.join("1").join("2").join("3").join("4");
    std::fs::create_dir_all(&depth5).unwrap();
    std::fs::write(depth5.join("supertonic-3-f16.gguf"), b"gguf").unwrap();

    let depth6 = deep_root
        .join("d1")
        .join("d2")
        .join("d3")
        .join("d4")
        .join("d5");
    std::fs::create_dir_all(&depth6).unwrap();
    std::fs::write(depth6.join("kokoro-82m-q8_0.gguf"), b"gguf").unwrap();

    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/link",
        Some(&token),
        Some(json!({ "path": deep_root.to_str().unwrap() })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let deep_cat: Value = serde_json::from_slice(&body).unwrap();
    let supertonic = deep_cat["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "supertonic-3")
        .unwrap();
    let kokoro = deep_cat["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "kokoro-82m")
        .unwrap();
    assert_eq!(supertonic["install"]["state"], "installed");
    assert_eq!(kokoro["install"]["state"], "downloadable");
}

#[tokio::test]
async fn round1_regression_utf8_split_voice_id_encoding_pcm_from_and_abort() {
    use axum::response::IntoResponse;

    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;

    let captured_paths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let paths_ref = captured_paths.clone();
    let (xai_hold_tx, xai_hold_rx) = tokio::sync::watch::channel(false);
    let (abort_started_tx, abort_started_rx) = tokio::sync::oneshot::channel::<()>();
    let abort_started_tx = Arc::new(Mutex::new(Some(abort_started_tx)));
    let (abort_dropped_tx, abort_dropped_rx) = tokio::sync::oneshot::channel::<()>();
    let abort_dropped_tx = Arc::new(Mutex::new(Some(abort_dropped_tx)));

    let mock_router = Router::new()
        .route(
            "/v1/text-to-speech/:voice/stream/with-timestamps",
            post({
                let paths_ref = paths_ref.clone();
                let abort_started_tx = abort_started_tx.clone();
                let abort_dropped_tx = abort_dropped_tx.clone();
                move |req: Request<Body>| {
                    let paths_ref = paths_ref.clone();
                    let abort_started_tx = abort_started_tx.clone();
                    let abort_dropped_tx = abort_dropped_tx.clone();
                    async move {
                        let raw_path = req.uri().path().to_owned();
                        paths_ref.lock().unwrap().push(raw_path.clone());
                        let body_bytes = to_bytes(req.into_body(), 1024 * 1024).await.unwrap();
                        let payload: Value = serde_json::from_slice(&body_bytes).unwrap();
                        let text = payload["text"].as_str().unwrap_or("").to_owned();

                        if text == "HOLD_FOREVER" {
                            struct NotifyDrop(Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>);
                            impl Drop for NotifyDrop {
                                fn drop(&mut self) {
                                    if let Some(tx) = self.0.lock().unwrap().take() {
                                        let _ = tx.send(());
                                    }
                                }
                            }
                            let _drop_notifier = NotifyDrop(abort_dropped_tx);
                            if let Some(tx) = abort_started_tx.lock().unwrap().take() {
                                let _ = tx.send(());
                            }
                            futures_util::future::pending::<()>().await;
                        }

                        // Multi-byte UTF-8 text ("café 日本語 🚀") split mid-codepoint across chunks!
                        let chars: Vec<String> = text.chars().map(|c| c.to_string()).collect();
                        let starts: Vec<f64> = (0..chars.len()).map(|i| i as f64 * 0.02).collect();
                        let ends: Vec<f64> =
                            (0..chars.len()).map(|i| (i + 1) as f64 * 0.02).collect();
                        let line1 = format!(
                            "{}\n",
                            json!({
                                "audio_base64": null,
                                "alignment": {
                                    "characters": chars,
                                    "character_start_times_seconds": starts,
                                    "character_end_times_seconds": ends,
                                }
                            })
                        );
                        let line2 = format!(
                            "{}\n",
                            json!({
                                "audio_base64": STANDARD.encode(mp3_frame(7)),
                                "alignment": null,
                            })
                        );
                        let mut full = line1.into_bytes();
                        full.extend_from_slice(line2.as_bytes());
                        // Split right in the middle of the first multi-byte UTF-8 sequence (`é` = 0xC3 0xA9).
                        let split_at = full.iter().position(|&b| b == 0xc3).unwrap() + 1;
                        let part1 = full[..split_at].to_vec();
                        let part2 = full[split_at..].to_vec();
                        let stream = futures_util::stream::iter(vec![
                            Ok::<_, std::io::Error>(part1),
                            Ok::<_, std::io::Error>(part2),
                        ]);
                        (StatusCode::OK, Body::from_stream(stream)).into_response()
                    }
                }
            }),
        )
        .route(
            "/v1/tts",
            post({
                let xai_hold_rx = xai_hold_rx.clone();
                move |Json(payload): Json<Value>| {
                    let hold_rx = xai_hold_rx.clone();
                    async move {
                        let text = payload["text"].as_str().unwrap_or("");
                        if text == "BAD_PCM_RATE" {
                            return (
                                [(header::CONTENT_TYPE, "audio/pcm;rate=garbage")],
                                vec![0u8, 1u8],
                            )
                                .into_response();
                        }
                        if text == "ODD_PCM_CHUNKS" {
                            // 4 full-scale i16 samples split 3 bytes + 5 bytes across chunks.
                            let samples: [i16; 4] = [0x7fff, -0x7fff, 0x7fff, -0x7fff];
                            let mut bytes = Vec::new();
                            for s in samples {
                                bytes.extend_from_slice(&s.to_le_bytes());
                            }
                            let c1 = bytes[..3].to_vec();
                            let c2 = bytes[3..].to_vec();
                            let stream = futures_util::stream::iter(vec![
                                Ok::<_, std::io::Error>(c1),
                                Ok::<_, std::io::Error>(c2),
                            ]);
                            return (
                                [(header::CONTENT_TYPE, "audio/pcm;rate=24000;channels=1")],
                                Body::from_stream(stream),
                            )
                                .into_response();
                        }
                        // Live streaming test for `from > 0`: emit one MP3 frame immediately,
                        // then wait until `hold_rx` becomes true before finishing.
                        let stream = futures_util::stream::unfold(0u8, move |step| {
                            let mut hold_rx = hold_rx.clone();
                            async move {
                                match step {
                                    0 => Some((Ok::<_, std::io::Error>(mp3_frame(42)), 1)),
                                    1 => {
                                        let _ = hold_rx.wait_for(|&done| done).await;
                                        Some((Ok::<_, std::io::Error>(mp3_frame(43)), 2))
                                    }
                                    _ => None,
                                }
                            }
                        });
                        (
                            [(header::CONTENT_TYPE, "audio/mpeg")],
                            Body::from_stream(stream),
                        )
                            .into_response()
                    }
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_server =
        tokio::spawn(async move { axum::serve(listener, mock_router).await.unwrap() });
    let mock_base = format!("http://{mock_addr}");
    state
        .voice
        .set_cloud_endpoints(&mock_base, &mock_base, &mock_base);

    let app = router(state.clone());
    let token = mint_token(&state, &["orchestration:operate", "settings:write"]).await;

    // Save ElevenLabs and xAI keys.
    for (prov, key) in [("elevenlabs", "el-key"), ("xai", "xai-key")] {
        let (status, _, _) = send_req(
            &app,
            Method::POST,
            &format!("/api/voice/cloud/{prov}/key"),
            Some(&token),
            Some(json!({ "key": key })),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }

    // 1. ElevenLabs hyphenated voice ID stays verbatim (`voice-123`) AND mid-codepoint UTF-8 split succeeds.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/elevenlabs/stream",
        Some(&token),
        Some(json!({
            "text": "café 日本語",
            "model": "eleven_v3",
            "voice": "voice-123",
            "speed": 1.0,
            "language": "en"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let el_token = serde_json::from_slice::<Value>(&body).unwrap()["token"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        captured_paths.lock().unwrap()[0],
        "/v1/text-to-speech/voice-123/stream/with-timestamps"
    );
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/timings",
        Some(&token),
        Some(json!({ "token": el_token, "after": 0 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let timings: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(timings["done"], true);
    assert_eq!(timings["words"].as_array().unwrap().len(), 2);

    // 2. Invalid PCM rate (`audio/pcm;rate=garbage`) fails with 422 `unavailable`.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/xai/stream",
        Some(&token),
        Some(json!({
            "text": "BAD_PCM_RATE",
            "model": "",
            "voice": "",
            "speed": 1.0,
            "language": "en"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "_tag": "SpeechSynthesisError", "provider": "xai", "reason": "unavailable" })
    );

    // 3. Odd-byte-split PCM chunks carry the trailing byte cleanly and report loudness levels.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/xai/stream",
        Some(&token),
        Some(json!({
            "text": "ODD_PCM_CHUNKS",
            "model": "",
            "voice": "",
            "speed": 1.0,
            "language": "en"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let pcm_token = serde_json::from_slice::<Value>(&body).unwrap()["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let (_, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/timings",
        Some(&token),
        Some(json!({ "token": pcm_token, "after": 0, "levelsAfter": 0 })),
    )
    .await;
    let pcm_timings: Value = serde_json::from_slice(&body).unwrap();
    let levels = pcm_timings["levels"].as_array().unwrap();
    assert!(!levels.is_empty());
    assert!(levels.iter().all(|l| l["level"].as_f64().unwrap() == 1.0));

    // 4. `from > 0` on xAI returns `{ token }` immediately while upstream stream is still open.
    let (status, _, body) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        send_req(
            &app,
            Method::POST,
            "/api/voice/synthesis/xai/stream",
            Some(&token),
            Some(json!({
                "text": "Read this reply.",
                "model": "",
                "voice": "",
                "speed": 1.0,
                "language": "en",
                "from": 5
            })),
        ),
    )
    .await
    .expect("xAI stream with from > 0 must not stall until stream completion");
    assert_eq!(status, StatusCode::OK);
    assert!(serde_json::from_slice::<Value>(&body).unwrap()["token"].is_string());
    let _ = xai_hold_tx.send(true);

    // 5. Dropping `start_synthesis` while awaiting first audio aborts the spawned task.
    let state_clone = state.clone();
    let handle = tokio::spawn(async move {
        let _ = state_clone
            .voice
            .start_synthesis(
                "elevenlabs",
                &json!({
                    "text": "HOLD_FOREVER",
                    "model": "",
                    "voice": "voice-123",
                    "speed": 1.0,
                    "language": "en"
                }),
            )
            .await;
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), abort_started_rx)
        .await
        .expect("upstream request started")
        .unwrap();
    handle.abort();
    // Once the caller task is cancelled, the spawned synthesis task aborts and drops the HTTP request.
    tokio::time::timeout(std::time::Duration::from_secs(2), abort_dropped_rx)
        .await
        .expect("spawned synthesis task must abort on caller disconnect")
        .unwrap();

    mock_server.abort();
}

#[tokio::test]
async fn round1_regression_concurrent_elevenlabs_key_writes_leave_no_stale_sibling() {
    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;
    let reference = json!({ "provider": "work", "reference": "op://Work/Voice/key" });

    let mut handles = Vec::new();
    for i in 0..16 {
        let s = state.clone();
        let val = if i % 2 == 0 {
            json!(format!("el-literal-{i}"))
        } else {
            reference.clone()
        };
        handles.push(tokio::spawn(async move {
            s.voice.set_key("elevenlabs", &val).await.unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    assert!(state.voice.elevenlabs_configured().unwrap());
    let stored = state.settings.get_speech_key("elevenlabs").unwrap();
    assert!(
        stored
            .as_str()
            .is_some_and(|s| s.starts_with("el-literal-"))
            || stored == reference,
        "unexpected elevenlabs stored credential after concurrent writes: {stored}"
    );
}

fn build_recording(options: &Value) -> Vec<u8> {
    let opts = serde_json::to_vec(options).unwrap();
    let mut out = Vec::with_capacity(4 + opts.len() + 16);
    out.extend_from_slice(&(opts.len() as u32).to_le_bytes());
    out.extend_from_slice(&opts);
    for _ in 0..4 {
        out.extend_from_slice(&0.0_f32.to_le_bytes());
    }
    out
}

#[test]
fn round2_regression_parse_non_negative_int_safe_int_bounds() {
    use super::synthesis::parse_non_negative_int;

    let max_safe: u64 = (1u64 << 53) - 1;
    assert_eq!(parse_non_negative_int(&json!(0)), Some(0));
    assert_eq!(parse_non_negative_int(&json!(0.0)), Some(0));
    assert_eq!(parse_non_negative_int(&json!(42)), Some(42));
    assert_eq!(parse_non_negative_int(&json!(42.0)), Some(42));
    assert_eq!(
        parse_non_negative_int(&json!(max_safe)),
        usize::try_from(max_safe).ok()
    );
    assert_eq!(
        parse_non_negative_int(&json!(max_safe as f64)),
        usize::try_from(max_safe).ok()
    );

    // Beyond JS MAX_SAFE_INTEGER (2^53 - 1) and float saturation at 2^64 must be rejected.
    assert_eq!(parse_non_negative_int(&json!(max_safe + 1)), None);
    assert_eq!(parse_non_negative_int(&json!((max_safe + 1) as f64)), None);
    assert_eq!(parse_non_negative_int(&json!(18446744073709551616.0)), None);
    assert_eq!(parse_non_negative_int(&json!(u64::MAX)), None);
    assert_eq!(parse_non_negative_int(&json!(-1)), None);
    assert_eq!(parse_non_negative_int(&json!(-1.0)), None);
    assert_eq!(parse_non_negative_int(&json!(1.5)), None);
    assert_eq!(parse_non_negative_int(&json!("0")), None);
}

#[tokio::test]
async fn round2_regression_abort_wakes_reader_and_expired_job_refuses_read() {
    use axum::response::IntoResponse;
    use futures_util::StreamExt;

    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;

    let mock_router = Router::new().route(
        "/v1/tts",
        post(|| async move {
            // Emit one MP3 frame immediately, then stay open indefinitely.
            let stream = futures_util::stream::unfold(0u8, |step| async move {
                match step {
                    0 => Some((Ok::<_, std::io::Error>(mp3_frame(11)), 1)),
                    _ => futures_util::future::pending().await,
                }
            });
            (
                [(header::CONTENT_TYPE, "audio/mpeg")],
                Body::from_stream(stream),
            )
                .into_response()
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_server =
        tokio::spawn(async move { axum::serve(listener, mock_router).await.unwrap() });
    let mock_base = format!("http://{mock_addr}");
    state
        .voice
        .set_cloud_endpoints(&mock_base, &mock_base, &mock_base);

    let app = router(state.clone());
    let token = mint_token(&state, &["orchestration:operate", "settings:write"]).await;
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/xai/key",
        Some(&token),
        Some(json!({ "key": "xai-key" })),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/xai/stream",
        Some(&token),
        Some(json!({
            "text": "Keep open",
            "model": "",
            "voice": "",
            "speed": 1.0,
            "language": "en"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let stream_token = serde_json::from_slice::<Value>(&body).unwrap()["token"]
        .as_str()
        .unwrap()
        .to_owned();

    // Attach an active audio reader and consume the first chunk.
    let mut audio_stream = Box::pin(
        state
            .voice
            .read_synthesis_audio(&stream_token, None)
            .expect("reader attaches"),
    );
    let first = tokio::time::timeout(std::time::Duration::from_secs(2), audio_stream.next())
        .await
        .expect("first chunk arrives")
        .expect("stream has first item")
        .expect("first chunk ok");
    assert_eq!(first, mp3_frame(11));

    // Start waiting on timings concurrently.
    let state_timings = state.clone();
    let tok_timings = stream_token.clone();
    let timings_task = tokio::spawn(async move {
        state_timings
            .voice
            .synthesis_timings(&json!({ "token": tok_timings, "after": 0 }))
            .await
            .unwrap()
    });

    // Abort the producer task; FinishOnDrop must wake both the audio stream (with error)
    // and the waiting timings call (with done: true, no durationSeconds) instead of hanging.
    assert!(state.voice.synthesis_service().abort_job(&stream_token));

    let next_item = tokio::time::timeout(std::time::Duration::from_secs(2), audio_stream.next())
        .await
        .expect("audio stream must wake on producer abort")
        .expect("audio stream yields error item");
    assert!(next_item.is_err());

    let timings_val = tokio::time::timeout(std::time::Duration::from_secs(2), timings_task)
        .await
        .expect("timings must wake on producer abort")
        .unwrap();
    assert_eq!(timings_val["done"], true);
    assert!(timings_val.get("durationSeconds").is_none());

    // Simulate the TOCTOU window where idle expiry marked `expired = true` before map removal:
    // `read_audio` must reject the job immediately with `None`.
    assert!(state
        .voice
        .synthesis_service()
        .mark_job_expired(&stream_token));
    assert!(state
        .voice
        .read_synthesis_audio(&stream_token, None)
        .is_none());

    mock_server.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn round2_regression_link_local_preserves_symlinks_and_stops_symlink_loops() {
    use std::os::unix::fs::symlink;

    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;
    let app = router(state.clone());
    let token = mint_token(
        &state,
        &["orchestration:operate", "settings:write", "filesystem:read"],
    )
    .await;

    // HuggingFace Hub layout: snapshots/<rev>/kokoro-82m-q8_0.gguf -> ../../blobs/<sha256>
    let blobs = dir.path().join("blobs");
    let snap = dir.path().join("snapshots").join("rev1");
    std::fs::create_dir_all(&blobs).unwrap();
    std::fs::create_dir_all(&snap).unwrap();
    let blob_path = blobs.join("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef");
    std::fs::write(&blob_path, b"gguf-data").unwrap();
    let link_file = snap.join("kokoro-82m-q8_0.gguf");
    symlink(&blob_path, &link_file).unwrap();

    // 1. Direct file symlink link preserves filename and links kokoro-82m.
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/link",
        Some(&token),
        Some(json!({ "path": link_file.to_str().unwrap() })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let catalog: Value = serde_json::from_slice(&body).unwrap();
    let kokoro = catalog["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "kokoro-82m")
        .unwrap();
    assert_eq!(kokoro["install"]["state"], "installed");
    assert!(
        kokoro["install"]["linkedFrom"]
            .as_str()
            .unwrap()
            .ends_with("kokoro-82m-q8_0.gguf"),
        "expected linkedFrom to preserve symlink filename, got {:?}",
        kokoro["install"]["linkedFrom"]
    );

    // Unlink before testing directory walk with symlink loop.
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/remove",
        Some(&token),
        Some(json!({ "modelId": "kokoro-82m" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // 2. Directory containing both the HF snapshot symlink and a directory symlink loop (`loop -> ..`).
    symlink(dir.path(), snap.join("loop_to_root")).unwrap();
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/local/models/link",
        Some(&token),
        Some(json!({ "path": snap.to_str().unwrap() })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let catalog: Value = serde_json::from_slice(&body).unwrap();
    let kokoro = catalog["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "kokoro-82m")
        .unwrap();
    assert_eq!(kokoro["install"]["state"], "installed");
    assert!(kokoro["install"]["linkedFrom"]
        .as_str()
        .unwrap()
        .ends_with("kokoro-82m-q8_0.gguf"));
}

#[tokio::test]
async fn round2_regression_pcm_duration_multipiece_levels_and_job_caps() {
    use axum::response::IntoResponse;

    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;

    let mock_router = Router::new().route(
        "/v1/tts",
        post(|Json(payload): Json<Value>| async move {
            let text = payload["text"].as_str().unwrap_or("");
            if text.starts_with("PCM_MULTI") {
                // 24,000 mono i16 samples at 24 kHz = exactly 1.0 second per piece.
                // Include 0xFF/0xFB bytes (sample -1281 = 0xFAFF / 0xFBFF) to verify raw PCM
                // is NOT fed into Mp3Duration.
                let mut bytes = Vec::with_capacity(24_000 * 2);
                for _ in 0..24_000 {
                    bytes.extend_from_slice(&[0xffu8, 0xfbu8]);
                }
                return (
                    [(header::CONTENT_TYPE, "audio/pcm;rate=24000;channels=1")],
                    bytes,
                )
                    .into_response();
            }
            if text.starts_with("HUGE_PIECE") {
                // 17 MiB per piece -> 2 pieces = 34 MiB > 32 MiB cumulative job cap.
                let mut big = vec![0u8; 17 * 1024 * 1024];
                let hdr = mp3_frame(5);
                big[..hdr.len()].copy_from_slice(&hdr);
                return ([(header::CONTENT_TYPE, "audio/mpeg")], big).into_response();
            }
            ([(header::CONTENT_TYPE, "audio/mpeg")], mp3_frame(1)).into_response()
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_server =
        tokio::spawn(async move { axum::serve(listener, mock_router).await.unwrap() });
    let mock_base = format!("http://{mock_addr}");
    state
        .voice
        .set_cloud_endpoints(&mock_base, &mock_base, &mock_base);

    let app = router(state.clone());
    let token = mint_token(&state, &["orchestration:operate", "settings:write"]).await;
    let (status, _, _) = send_req(
        &app,
        Method::POST,
        "/api/voice/cloud/xai/key",
        Some(&token),
        Some(json!({ "key": "xai-key" })),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // 1. Multi-piece PCM: >1,000 chars splits into 2 pieces of 1.0s each -> durationSeconds == 2.0,
    //    and piece 2 levels advance past 1.0s instead of restarting at 0.0s.
    let long_pcm_text = format!(
        "PCM_MULTI {}. PCM_MULTI {}.",
        "word ".repeat(140),
        "word ".repeat(140)
    );
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/xai/stream",
        Some(&token),
        Some(json!({
            "text": long_pcm_text,
            "model": "",
            "voice": "",
            "speed": 1.0,
            "language": "en"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let pcm_tok = serde_json::from_slice::<Value>(&body).unwrap()["token"]
        .as_str()
        .unwrap()
        .to_owned();

    let mut all_levels: Vec<Value> = Vec::new();
    let mut final_timings = Value::Null;
    for _ in 0..20 {
        let (st, _, b) = send_req(
            &app,
            Method::POST,
            "/api/voice/synthesis/timings",
            Some(&token),
            Some(json!({ "token": pcm_tok, "after": 0, "levelsAfter": all_levels.len() })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let v: Value = serde_json::from_slice(&b).unwrap();
        if let Some(arr) = v["levels"].as_array() {
            all_levels.extend(arr.iter().cloned());
        }
        if v["done"] == true {
            final_timings = v;
            break;
        }
    }
    assert_eq!(final_timings["done"], true);
    let dur = final_timings["durationSeconds"]
        .as_f64()
        .expect("PCM durationSeconds present");
    assert!(
        (dur - 2.0).abs() < 1e-6,
        "expected 2.0s PCM duration across 2 pieces, got {dur}"
    );
    assert!(
        all_levels
            .iter()
            .any(|l| l["seconds"].as_f64().unwrap() >= 1.5),
        "expected piece 2 levels to advance past 1.5s, max was {:?}",
        all_levels
            .iter()
            .filter_map(|l| l["seconds"].as_f64())
            .reduce(f64::max)
    );

    // 2. Cumulative per-job audio byte cap across pieces: 2 pieces * 17 MiB > 32 MiB fails job.
    let huge_text = format!(
        "HUGE_PIECE {}. HUGE_PIECE {}.",
        "word ".repeat(140),
        "word ".repeat(140)
    );
    let (status, _, body) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/xai/stream",
        Some(&token),
        Some(json!({
            "text": huge_text,
            "model": "",
            "voice": "",
            "speed": 1.0,
            "language": "en"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let huge_tok = serde_json::from_slice::<Value>(&body).unwrap()["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let (st, _, b) = send_req(
        &app,
        Method::POST,
        "/api/voice/synthesis/timings",
        Some(&token),
        Some(json!({ "token": huge_tok, "after": 0 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let huge_timings: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(huge_timings["done"], true);
    assert!(
        huge_timings.get("durationSeconds").is_none(),
        "job exceeding cumulative MAX_SYNTHESIS_BYTES must fail and omit durationSeconds"
    );

    // 3. SynthesisService job map is capped at MAX_SYNTHESIS_JOBS, evicting oldest idle jobs.
    let max_jobs = super::synthesis::MAX_SYNTHESIS_JOBS;
    let mut created_tokens = Vec::new();
    for i in 0..(max_jobs + 4) {
        let (st, _, b) = send_req(
            &app,
            Method::POST,
            "/api/voice/synthesis/xai/stream",
            Some(&token),
            Some(json!({
                "text": format!("Job {i}"),
                "model": "",
                "voice": "",
                "speed": 1.0,
                "language": "en"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        created_tokens.push(
            serde_json::from_slice::<Value>(&b).unwrap()["token"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    assert!(
        state.voice.synthesis_service().job_count() <= max_jobs,
        "job_count {} exceeded cap {max_jobs}",
        state.voice.synthesis_service().job_count()
    );
    // Oldest jobs (including pcm_tok) were evicted; newest job is still readable.
    assert!(state.voice.read_synthesis_audio(&pcm_tok, None).is_none());
    assert!(state
        .voice
        .read_synthesis_audio(created_tokens.last().unwrap(), None)
        .is_some());

    mock_server.abort();
}

#[tokio::test]
async fn round2_regression_openrouter_signin_bounds_outcomes_and_exchange_body() {
    use super::openrouter_signin::{
        OpenRouterSignIn, OpenRouterSignInErrorReason, MAX_EXCHANGE_BODY_BYTES, MAX_OUTCOMES,
    };

    let mock_router = Router::new().route(
        "/api/v1/auth/keys",
        post(|Json(payload): Json<Value>| async move {
            let code = payload["code"].as_str().unwrap_or("");
            if code == "oversized" {
                let pad = "x".repeat(MAX_EXCHANGE_BODY_BYTES + 1024);
                return (StatusCode::OK, format!(r#"{{"key":"{pad}"}}"#));
            }
            (StatusCode::OK, r#"{"key":"sk-or-valid"}"#.to_owned())
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_server =
        tokio::spawn(async move { axum::serve(listener, mock_router).await.unwrap() });
    let base = format!("http://{mock_addr}");
    let http = reqwest::Client::new();
    let signin = OpenRouterSignIn::new();

    // 1. Oversized exchange response (>64 KiB) is rejected as Unavailable.
    let started = signin.start(&base, None, "Test");
    let big_state = started["state"].as_str().unwrap().to_owned();
    let err = signin
        .finish(&http, &base, &big_state, "oversized", |_| async { Ok(()) })
        .await
        .unwrap_err();
    assert_eq!(err, OpenRouterSignInErrorReason::Unavailable);
    assert_eq!(signin.status(&big_state), "unavailable");

    // 2. Finishing > MAX_OUTCOMES sign-ins evicts the oldest outcomes.
    let mut states = Vec::new();
    for _ in 0..(MAX_OUTCOMES + 5) {
        let s = signin.start(&base, None, "Test")["state"]
            .as_str()
            .unwrap()
            .to_owned();
        signin
            .finish(&http, &base, &s, "ok-code", |_| async { Ok(()) })
            .await
            .unwrap();
        states.push(s);
    }
    assert_eq!(signin.status(&big_state), "expired");
    for evicted in &states[..5] {
        assert_eq!(signin.status(evicted), "expired");
    }
    for kept in &states[5..] {
        assert_eq!(signin.status(kept), "signed-in");
    }

    mock_server.abort();
}

#[tokio::test]
async fn round2_regression_speech_hints_validation_precedence_and_100_term_cap() {
    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;

    let captured_el_terms: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_xai_terms: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let el_ref = captured_el_terms.clone();
    let xai_ref = captured_xai_terms.clone();

    fn extract_multipart_field(raw: &[u8], field_name: &str) -> Vec<String> {
        let text = String::from_utf8_lossy(raw);
        let needle = format!("name=\"{field_name}\"");
        let mut values = Vec::new();
        for part in text.split("\r\n--") {
            if part.contains(&needle) {
                if let Some((_, body)) = part.split_once("\r\n\r\n") {
                    values.push(body.trim_end_matches("\r\n").to_owned());
                }
            }
        }
        values
    }

    let mock_router = Router::new()
        .route(
            "/v1/speech-to-text",
            post(move |req: Request<Body>| {
                let el_ref = el_ref.clone();
                async move {
                    let bytes = to_bytes(req.into_body(), 1024 * 1024).await.unwrap();
                    *el_ref.lock().unwrap() = extract_multipart_field(&bytes, "keyterms");
                    Json(json!({ "text": "hello elevenlabs" }))
                }
            }),
        )
        .route(
            "/v1/stt",
            post(move |req: Request<Body>| {
                let xai_ref = xai_ref.clone();
                async move {
                    let bytes = to_bytes(req.into_body(), 1024 * 1024).await.unwrap();
                    *xai_ref.lock().unwrap() = extract_multipart_field(&bytes, "keyterm");
                    Json(json!({ "text": "hello xai" }))
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_server =
        tokio::spawn(async move { axum::serve(listener, mock_router).await.unwrap() });
    let mock_base = format!("http://{mock_addr}");
    state
        .voice
        .set_cloud_endpoints(&mock_base, &mock_base, &mock_base);

    let app = router(state.clone());
    let token = mint_token(&state, &["orchestration:operate", "settings:write"]).await;
    for (prov, key) in [("elevenlabs", "el-key"), ("xai", "xai-key")] {
        let (st, _, _) = send_req(
            &app,
            Method::POST,
            &format!("/api/voice/cloud/{prov}/key"),
            Some(&token),
            Some(json!({ "key": key })),
        )
        .await;
        assert_eq!(st, StatusCode::NO_CONTENT);
    }

    // 1. Invalid speechHints payloads (null, >8 items, empty string, >50 UTF-16 units) -> 400 invalid_audio.
    let invalid_hints_cases = vec![
        json!(null),
        json!(["a", "b", "c", "d", "e", "f", "g", "h", "i"]),
        json!([""]),
        json!(["x".repeat(51)]),
    ];
    for bad_hints in invalid_hints_cases {
        let rec = build_recording(&json!({
            "speechLanguage": "en",
            "speechTranslateToEnglish": false,
            "speechCustomWords": [],
            "speechHints": bad_hints,
            "speechRemoveFillerWords": true
        }));
        let req = Request::builder()
            .method(Method::POST)
            .uri("/api/voice/cloud/elevenlabs/transcribe")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .body(Body::from(rec))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    // 2. Valid speechHints (2 hints, one >5 words) + 100 speechCustomWords:
    //    Hints take precedence ahead of custom words under the 100-term cap,
    //    and ElevenLabs additionally filters out >5-word entries.
    let custom_words: Vec<Value> = (0..100)
        .map(|i| json!({ "term": format!("term-{i:03}"), "aliases": [] }))
        .collect();
    let rec = build_recording(&json!({
        "speechLanguage": "en",
        "speechTranslateToEnglish": false,
        "speechCustomWords": custom_words,
        "speechHints": ["HintProject", "one two three four five six"],
        "speechRemoveFillerWords": true
    }));

    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/voice/cloud/elevenlabs/transcribe")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .body(Body::from(rec.clone()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    {
        let terms = captured_el_terms.lock().unwrap();
        // Combined list has 100 entries: ["HintProject", "one two three four five six", term-000..=term-097].
        // ElevenLabs drops the 6-word hint, leaving 99 keyterms starting with "HintProject" and ending at "term-097".
        assert_eq!(terms.len(), 99);
        assert_eq!(terms[0], "HintProject");
        assert_eq!(terms[1], "term-000");
        assert_eq!(terms[98], "term-097");
        assert!(!terms.iter().any(|t| t == "term-098" || t == "term-099"));
    }

    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/voice/cloud/xai/transcribe")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .body(Body::from(rec))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    {
        let terms = captured_xai_terms.lock().unwrap();
        assert_eq!(terms.len(), 100);
        assert_eq!(terms[0], "HintProject");
        assert_eq!(terms[1], "one two three four five six");
        assert_eq!(terms[2], "term-000");
        assert_eq!(terms[99], "term-097");
    }

    mock_server.abort();
}

#[test]
fn pcm16_flagged_recording_decodes_to_wav_and_rejects_odd_byte_length() {
    let opts = serde_json::to_vec(&serde_json::json!({
        "speechLanguage": "en",
        "speechTranslateToEnglish": false,
        "speechCustomWords": [],
        "speechRemoveFillerWords": false,
        "speechCorrectionWord": null,
    }))
    .unwrap();
    let samples: [i16; 4] = [-32768, -1234, 0, 32767];
    let mut payload = Vec::new();
    payload.extend_from_slice(&((opts.len() as u32) | super::PCM16_FLAG).to_le_bytes());
    payload.extend_from_slice(&opts);
    for s in samples {
        payload.extend_from_slice(&s.to_le_bytes());
    }
    let (_, pcm, encoding) = super::parse_recording(&payload).unwrap();
    assert_eq!(encoding, super::RecordingEncoding::Pcm16);
    let wav = super::wave(pcm, encoding == super::RecordingEncoding::Pcm16).unwrap();
    assert_eq!(&wav[..4], b"RIFF");
    assert_eq!(&wav[8..12], b"WAVE");
    assert_eq!(&wav[44..], pcm);

    let mut odd = Vec::new();
    odd.extend_from_slice(&((opts.len() as u32) | super::PCM16_FLAG).to_le_bytes());
    odd.extend_from_slice(&opts);
    odd.extend_from_slice(&[1, 2, 3]);
    assert!(matches!(
        super::parse_recording(&odd),
        Err(super::SpeechError::Invalid("invalid_audio"))
    ));
}

#[test]
fn long_dictation_allows_more_than_five_minutes_without_accepting_partial_samples() {
    let options = serde_json::to_vec(&serde_json::json!({
        "speechLanguage":"en","speechTranslateToEnglish":false,
        "speechCustomWords":[],"speechRemoveFillerWords":false,
    }))
    .unwrap();
    for (flag, width) in [(0, 4), (super::PCM16_FLAG, 2)] {
        let mut body = ((options.len() as u32) | flag).to_le_bytes().to_vec();
        body.extend_from_slice(&options);
        body.resize(body.len() + 301 * 16_000 * width, 0);
        let (_, pcm, encoding) = super::parse_recording(&body).unwrap();
        assert_eq!(
            super::wave(pcm, encoding == super::RecordingEncoding::Pcm16)
                .unwrap()
                .len(),
            44 + 301 * 32_000
        );
        body.pop();
        assert!(super::parse_recording(&body).is_err());
    }
}

fn m4a_request(audio: &[u8]) -> Vec<u8> {
    let metadata = serde_json::to_vec(&json!({
        "speechLanguage":"en","speechTranslateToEnglish":false,
        "speechCustomWords":[],"speechRemoveFillerWords":false,
    }))
    .unwrap();
    let mut body = ((metadata.len() as u32) | super::M4A_FLAG)
        .to_le_bytes()
        .to_vec();
    body.extend(metadata);
    body.extend(audio);
    body
}

#[tokio::test]
async fn m4a_passthrough_preserves_cloud_audio_and_rejects_invalid_framing() {
    const M4A: &[u8] = b"\0\0\0\x0dftypM4A \xff";
    let dir = tempdir().unwrap();
    let state = test_state(dir.path()).await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let bodies = requests.clone();
    let receive_file = move |bytes: axum::body::Bytes| {
        let bodies = bodies.clone();
        async move {
            bodies.lock().unwrap().push(bytes);
            Json(json!({"text":"recording"}))
        }
    };
    let remote = Router::new()
        .route("/v1/speech-to-text", post(receive_file.clone()))
        .route("/v1/stt", post(receive_file))
        .route(
            "/api/v1/models",
            get(|| async { Json(json!({"data":[{"id":"test/speech"}]})) }),
        )
        .route(
            "/api/v1/audio/transcriptions",
            post(|Json(input): Json<Value>| async move {
                assert_eq!(
                    input["input_audio"],
                    json!({"format":"m4a","data":STANDARD.encode(M4A)})
                );
                assert_eq!(input["provider"]["zdr"], true);
                Json(json!({"text":"recording"}))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, remote).await.unwrap() });
    state.voice.set_cloud_endpoints(&base, &base, &base);
    let app = router(state.clone());
    let token = mint_token(&state, &["orchestration:operate", "settings:write"]).await;
    let upload = |uri: String, body: Vec<u8>| {
        let request = Request::builder()
            .method(Method::POST)
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .body(Body::from(body))
            .unwrap();
        let app = app.clone();
        async move {
            let reply = app.oneshot(request).await.unwrap();
            let status = reply.status();
            let data = to_bytes(reply.into_body(), 1024 * 1024).await.unwrap();
            (status, serde_json::from_slice::<Value>(&data).unwrap())
        }
    };
    // Malformed input is rejected before provider credentials are consulted.
    let mut both_flags = m4a_request(M4A);
    both_flags[3] |= 0x80;
    for body in [
        m4a_request(b""),
        m4a_request(b"\0\0\0\0ftyp"),
        m4a_request(b"not an audio file"),
        both_flags,
    ] {
        for route in ["/api/voice/cloud/xai/transcribe", "/api/voice/transcribe"] {
            let (status, error) = upload(route.into(), body.clone()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(error["reason"], "invalid_audio");
            assert_eq!(error["_tag"], "EnvironmentRequestInvalidError");
        }
    }
    // A passthrough host cannot claim local decoding.
    let (_, error) = upload("/api/voice/transcribe".into(), m4a_request(M4A)).await;
    assert_eq!(error["reason"], "speech_unavailable");
    for provider in ["xai", "elevenlabs", "openrouter"] {
        let (status, _, _) = send_req(
            &app,
            Method::POST,
            &format!("/api/voice/cloud/{provider}/key"),
            Some(&token),
            Some(json!({"key":"test-key"})),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let (status, result) = upload(
            format!("/api/voice/cloud/{provider}/transcribe?model=test/speech"),
            m4a_request(M4A),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{result}");
        assert_eq!(result["text"], "recording");
    }
    server.abort();
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for bytes in requests.iter() {
        let headers = String::from_utf8_lossy(bytes).to_ascii_lowercase();
        assert!(headers.contains("filename=\"dictation.m4a\""));
        assert!(headers.contains("content-type: audio/mp4"));
        assert!(bytes.windows(M4A.len()).any(|chunk| chunk == M4A));
    }
}

use crate::{
    pull_requests,
    voice::{
        self,
        openrouter_signin::{self, SIGN_IN_PAGE_HEADERS},
        SpeechError,
    },
    AppState,
};
use axum::{
    body::{Body, Bytes},
    extract::{rejection::JsonRejection, DefaultBodyLimit, Path, Query, RawQuery, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use uuid::Uuid;

pub fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/api/voice/status", get(local_status))
        .route("/api/voice/models", get(local_models))
        .route("/api/voice/models/prepare", post(prepare_model))
        .route("/api/voice/models/unload", post(unload_model))
        .route("/api/voice/models/download", post(download_model))
        .route("/api/voice/models/select", post(select_model))
        .route("/api/voice/models/cancel", post(cancel_model))
        .route("/api/voice/models/remove", post(remove_model))
        .route("/api/voice/models/link", post(link_models))
        .route("/api/voice/acceleration", post(update_acceleration))
        .route("/api/voice/model-unload-timeout", post(update_timeout))
        .route(
            "/api/voice/transcribe",
            post(local_transcribe).layer(DefaultBodyLimit::max(voice::MAX_TRANSCRIBE_BODY_BYTES)),
        )
        .route(
            "/api/voice/synthesis/:provider/models",
            get(synthesis_models),
        )
        .route(
            "/api/voice/synthesis/:provider/stream",
            post(start_synthesis),
        )
        .route("/api/voice/synthesis/timings", post(synthesis_timings))
        .route("/api/voice/synthesis/math", post(speak_math))
        .route(
            "/api/voice/synthesis/local/prepare",
            post(prepare_synthesis_model),
        )
        .route(
            "/api/voice/synthesis/local/models/download",
            post(download_synthesis_model),
        )
        .route(
            "/api/voice/synthesis/local/models/cancel",
            post(cancel_synthesis_model),
        )
        .route(
            "/api/voice/synthesis/local/models/link",
            post(link_synthesis_models),
        )
        .route(
            "/api/voice/synthesis/local/models/remove",
            post(remove_synthesis_model),
        )
        .route("/api/voice/cloud/keys", get(keys))
        .route("/api/voice/cloud/:provider/key", post(set_key))
        .route(
            "/api/voice/cloud/openrouter/sign-in",
            post(start_openrouter_sign_in),
        )
        .route(
            "/api/voice/cloud/openrouter/sign-in/code",
            post(finish_openrouter_sign_in),
        )
        .route(
            "/api/voice/cloud/openrouter/sign-in/status",
            post(openrouter_sign_in_status),
        )
        .route("/api/voice/cloud/openrouter/models", get(models))
        .route(
            "/api/voice/cloud/:provider/transcribe",
            post(transcribe).layer(DefaultBodyLimit::max(voice::MAX_TRANSCRIBE_BODY_BYTES)),
        )
        .route("/api/voice/post-process", post(post_process))
        .route("/api/pull-requests/diff", post(diff))
}

/// Public voice routes whose own one-time state/token authenticates the request
/// (bypassing the environment session middleware).
pub fn public_routes() -> Router<Arc<AppState>> {
    Router::new()
        .route(
            "/api/voice/cloud/openrouter/callback",
            get(openrouter_callback),
        )
        .route("/api/voice/synthesis/audio", get(synthesis_audio))
}

fn can_read_filesystem(state: &AppState, headers: &HeaderMap) -> bool {
    crate::access_http::principal(state, headers)
        .is_ok_and(|session| session.has("filesystem:read"))
}

fn first_query_param(raw_query: Option<&str>, key: &str) -> Option<String> {
    url::form_urlencoded::parse(raw_query.unwrap_or("").as_bytes())
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.into_owned())
}

fn strip_dictation_host_paths(mut value: Value, can_read_fs: bool) -> Value {
    if !can_read_fs {
        if let Some(models) = value.get_mut("models").and_then(Value::as_array_mut) {
            for model in models {
                if let Some(obj) = model.as_object_mut() {
                    obj.shift_remove("linkedFrom");
                }
            }
        }
    }
    value
}

fn parse_json(body: Result<Json<Value>, JsonRejection>) -> Result<Value, SpeechError> {
    body.map(|Json(v)| v)
        .map_err(|_| SpeechError::Invalid("invalid_command"))
}

async fn local_status(State(s): State<Arc<AppState>>, h: HeaderMap) -> Response {
    response(&h, s.voice.local_status().await)
}

#[derive(Deserialize)]
struct Benchmarks {
    benchmarks: Option<String>,
}

async fn local_models(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Query(query): Query<Benchmarks>,
) -> Response {
    let can_read_fs = can_read_filesystem(&s, &h);
    response(
        &h,
        s.voice
            .local_models(query.benchmarks.as_deref() == Some("1"))
            .map(|v| strip_dictation_host_paths(v, can_read_fs)),
    )
}

async fn prepare_model(State(s): State<Arc<AppState>>, h: HeaderMap, body: Bytes) -> Response {
    if !body.is_empty() {
        return response(&h, Err(SpeechError::Invalid("invalid_command")));
    }
    match s.voice.prepare_local() {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => response(&h, Err(error)),
    }
}

async fn unload_model(State(s): State<Arc<AppState>>, h: HeaderMap, body: Bytes) -> Response {
    if !body.is_empty() {
        return response(&h, Err(SpeechError::Invalid("invalid_command")));
    }
    match s.voice.unload_local() {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => response(&h, Err(error)),
    }
}

async fn download_model(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Json(input): Json<Value>,
) -> Response {
    let can_read_fs = can_read_filesystem(&s, &h);
    response(
        &h,
        s.voice
            .local_update("download", &input)
            .map(|v| strip_dictation_host_paths(v, can_read_fs)),
    )
}

async fn cancel_model(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Json(input): Json<Value>,
) -> Response {
    let can_read_fs = can_read_filesystem(&s, &h);
    response(
        &h,
        s.voice
            .local_update("cancel", &input)
            .map(|v| strip_dictation_host_paths(v, can_read_fs)),
    )
}

async fn remove_model(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Json(input): Json<Value>,
) -> Response {
    let can_read_fs = can_read_filesystem(&s, &h);
    response(
        &h,
        s.voice
            .local_update("remove", &input)
            .map(|v| strip_dictation_host_paths(v, can_read_fs)),
    )
}

async fn link_models(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Json(input): Json<Value>,
) -> Response {
    response(&h, s.voice.local_update("link", &input))
}

async fn select_model(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Json(input): Json<Value>,
) -> Response {
    let can_read_fs = can_read_filesystem(&s, &h);
    response(
        &h,
        s.voice
            .local_update("select", &input)
            .map(|v| strip_dictation_host_paths(v, can_read_fs)),
    )
}

async fn update_acceleration(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Json(input): Json<Value>,
) -> Response {
    match s.voice.local_update("acceleration", &input) {
        Ok(_) => response(&h, s.voice.local_status().await),
        Err(error) => response(&h, Err(error)),
    }
}

async fn update_timeout(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Json(input): Json<Value>,
) -> Response {
    match s.voice.local_update("timeout", &input) {
        Ok(_) => response(&h, s.voice.local_status().await),
        Err(error) => response(&h, Err(error)),
    }
}

async fn local_transcribe(
    State(_s): State<Arc<AppState>>,
    h: HeaderMap,
    body: Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> Response {
    if h.get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/json"))
    {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported content-type: application/json",
        )
            .into_response();
    }
    // Local recognition is unavailable on this host. Malformed payloads are
    // rejected at the protocol boundary before reporting that service state.
    let result = body
        .map_err(|_| SpeechError::Invalid("invalid_audio"))
        .and_then(|bytes| voice::validate_recording(&bytes))
        .and(Err(SpeechError::Invalid("speech_unavailable")));
    response(&h, result)
}

async fn synthesis_models(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Path(provider): Path<String>,
) -> Response {
    let can_read_fs = can_read_filesystem(&s, &h);
    let result = async {
        let provider = voice::synthesis::synthesis_provider(&provider)?;
        s.voice.synthesis_models(provider, can_read_fs).await
    }
    .await;
    response(&h, result)
}

async fn start_synthesis(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Path(provider): Path<String>,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let result = async {
        let provider = voice::synthesis::synthesis_provider(&provider)?;
        let input = parse_json(body)?;
        s.voice.start_synthesis(provider, &input).await
    }
    .await;
    response(&h, result)
}

async fn synthesis_timings(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let result = async {
        let input = parse_json(body)?;
        s.voice.synthesis_timings(&input).await
    }
    .await;
    response(&h, result)
}

async fn speak_math(
    State(_s): State<Arc<AppState>>,
    h: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let result = parse_json(body).and_then(|input| voice::synthesis::speak_math(&input));
    response(&h, result)
}

async fn prepare_synthesis_model(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let result = parse_json(body).and_then(|input| s.voice.prepare_synthesis_local(&input));
    match result {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => response(&h, Err(err)),
    }
}

async fn download_synthesis_model(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let can_read_fs = can_read_filesystem(&s, &h);
    let result =
        parse_json(body).and_then(|input| s.voice.download_synthesis_local(&input, can_read_fs));
    response(&h, result)
}

async fn cancel_synthesis_model(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let can_read_fs = can_read_filesystem(&s, &h);
    let result =
        parse_json(body).and_then(|input| s.voice.cancel_synthesis_local(&input, can_read_fs));
    response(&h, result)
}

async fn link_synthesis_models(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let result = async {
        let input = parse_json(body)?;
        s.voice.link_synthesis_local(&input).await
    }
    .await;
    response(&h, result)
}

async fn remove_synthesis_model(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let can_read_fs = can_read_filesystem(&s, &h);
    let result =
        parse_json(body).and_then(|input| s.voice.remove_synthesis_local(&input, can_read_fs));
    response(&h, result)
}

async fn synthesis_audio(
    State(s): State<Arc<AppState>>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    let Some(token) = first_query_param(raw_query.as_deref(), "token") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let at = first_query_param(raw_query.as_deref(), "at")
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v >= 0.0);
    let Some(stream) = s.voice.read_synthesis_audio(&token, at) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "audio/mpeg")
        .header(header::CACHE_CONTROL, "no-store, no-transform")
        .body(Body::from_stream(stream))
        .expect("valid audio stream response")
}

async fn start_openrouter_sign_in(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let result = parse_json(body).and_then(|input| {
        let label = crate::environment_http::descriptor_value(&s)["label"]
            .as_str()
            .unwrap_or("T3 Code")
            .to_owned();
        s.voice.start_openrouter_sign_in(&input, &label)
    });
    response(&h, result)
}

async fn finish_openrouter_sign_in(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let result = async {
        let input = parse_json(body)?;
        s.voice.finish_openrouter_sign_in(&input).await
    }
    .await;
    match result {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => response(&h, Err(err)),
    }
}

async fn openrouter_sign_in_status(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let result = parse_json(body).and_then(|input| s.voice.openrouter_sign_in_status(&input));
    response(&h, result)
}

async fn openrouter_callback(
    State(s): State<Arc<AppState>>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    let state = first_query_param(raw_query.as_deref(), "state").filter(|v| !v.is_empty());
    let code = first_query_param(raw_query.as_deref(), "code").filter(|v| !v.is_empty());
    let outcome = match (state.as_deref(), code.as_deref()) {
        (Some(state), Some(code)) => Some(s.voice.finish_openrouter_callback(state, code).await),
        _ => None,
    };
    let signed_in = matches!(outcome, Some(Ok(())));
    let (title, detail) = if signed_in {
        (
            "Signed in to OpenRouter",
            "Return to T3 Code. You can close this tab.",
        )
    } else {
        (
            "OpenRouter sign-in didn’t finish",
            match outcome {
                Some(Err(reason)) => reason.message(),
                _ => "OpenRouter didn’t send a sign-in. Return to T3 Code and sign in again.",
            },
        )
    };
    let html = openrouter_signin::sign_in_page(title, detail);
    let mut builder = Response::builder()
        .status(if signed_in {
            StatusCode::OK
        } else {
            StatusCode::BAD_REQUEST
        })
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8");
    for (k, v) in SIGN_IN_PAGE_HEADERS {
        builder = builder.header(k, v);
    }
    builder.body(Body::from(html)).expect("valid sign-in page")
}

fn response(headers: &HeaderMap, result: Result<Value, SpeechError>) -> Response {
    let (status, tag, code, reason) = match result {
        Ok(value) => return Json(value).into_response(),
        Err(SpeechError::Cloud(provider, reason)) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({"_tag":"CloudSpeechError","provider":provider,"reason":reason})),
            )
                .into_response()
        }
        Err(SpeechError::Synthesis(provider, reason)) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({"_tag":"SpeechSynthesisError","provider":provider,"reason":reason})),
            )
                .into_response()
        }
        Err(SpeechError::OpenRouterSignIn(reason)) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({"_tag":"OpenRouterSignInError","reason":reason.as_str()})),
            )
                .into_response()
        }
        Err(SpeechError::Invalid(reason)) => (
            StatusCode::BAD_REQUEST,
            "EnvironmentRequestInvalidError",
            "invalid_request",
            reason,
        ),
        Err(SpeechError::Internal) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "EnvironmentInternalError",
            "internal_error",
            "internal_error",
        ),
    };
    let trace = headers
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
        .and_then(|p| p.split('-').nth(1))
        .filter(|id| {
            id.len() == 32
                && id.bytes().all(|c| c.is_ascii_hexdigit())
                && id.bytes().any(|c| c != b'0')
        })
        .map(str::to_owned)
        .unwrap_or_else(|| Uuid::new_v4().simple().to_string());
    (
        status,
        Json(json!({"_tag":tag,"code":code,"reason":reason,"traceId":trace})),
    )
        .into_response()
}
async fn keys(State(s): State<Arc<AppState>>, h: HeaderMap) -> Response {
    response(&h, s.voice.cloud_keys().await)
}
async fn set_key(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Path(kind): Path<String>,
    Json(input): Json<Value>,
) -> Response {
    let result = async {
        let kind = voice::provider(&kind)?;
        let key = input
            .get("key")
            .ok_or(SpeechError::Invalid("invalid_command"))?;
        s.voice.set_key(kind, key).await
    }
    .await;
    match result {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => response(&h, Err(e)),
    }
}
async fn models(State(s): State<Arc<AppState>>, h: HeaderMap) -> Response {
    response(&h, s.voice.cloud_models().await)
}
#[derive(Deserialize)]
struct ModelQuery {
    model: Option<String>,
}
async fn transcribe(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Path(kind): Path<String>,
    Query(query): Query<ModelQuery>,
    data: Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> Response {
    response(
        &h,
        async {
            let kind = voice::provider(&kind)?;
            let data = data.map_err(|_| SpeechError::Invalid("invalid_audio"))?;
            s.voice.transcribe(kind, query.model.as_deref(), data).await
        }
        .await,
    )
}
async fn post_process(
    State(s): State<Arc<AppState>>,
    h: HeaderMap,
    Json(input): Json<Value>,
) -> Response {
    response(&h, voice::post_process(&input, &s.provider_command).await)
}
async fn diff(State(s): State<Arc<AppState>>, Json(input): Json<Value>) -> Response {
    if input["projectId"].as_str().is_none()
        || input["repository"].as_str().is_none()
        || input["number"].as_u64().is_none()
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let cli = s.issues.lock().await.gh.clone();
    match pull_requests::read(&s, &cli, "diff", &input).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, Json(e)).into_response(),
    }
}

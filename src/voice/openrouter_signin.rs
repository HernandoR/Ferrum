use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use futures_util::StreamExt;
use indexmap::IndexMap;
use rand::{rngs::OsRng, RngCore};
use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    future::Future,
    sync::Mutex,
    time::{Duration, Instant},
};

pub(crate) const OPENROUTER_CALLBACK_PATH: &str = "/api/voice/cloud/openrouter/callback";
const AUTHORIZE_PATH: &str = "/auth";
const EXCHANGE_PATH: &str = "/api/v1/auth/keys";
// OpenRouter's codes last ten minutes; a sign-in left open longer is abandoned.
const SIGN_IN_LIFETIME: Duration = Duration::from_secs(10 * 60);
const MAX_PENDING: usize = 16;
pub(crate) const MAX_OUTCOMES: usize = 64;
pub(crate) const MAX_EXCHANGE_BODY_BYTES: usize = 64 * 1024;

pub(crate) const SIGN_IN_PAGE_HEADERS: [(&str, &str); 4] = [
    ("cache-control", "no-store"),
    ("referrer-policy", "no-referrer"),
    ("x-content-type-options", "nosniff"),
    (
        "content-security-policy",
        "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'",
    ),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenRouterSignInErrorReason {
    Expired,
    Rejected,
    Unavailable,
}

impl OpenRouterSignInErrorReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Expired => "expired",
            Self::Rejected => "rejected",
            Self::Unavailable => "unavailable",
        }
    }

    pub fn message(self) -> &'static str {
        match self {
            Self::Expired => "This OpenRouter sign-in expired. Sign in again.",
            Self::Rejected => "OpenRouter didn’t accept this sign-in. Sign in again.",
            Self::Unavailable => "Couldn’t reach OpenRouter. Try again.",
        }
    }
}

struct PendingSignIn {
    verifier: String,
    expires_at: Instant,
}

struct FinishedSignIn {
    status: &'static str,
    expires_at: Instant,
}

struct SignInState {
    pending: IndexMap<String, PendingSignIn>,
    outcomes: IndexMap<String, FinishedSignIn>,
}

/// OpenRouter's OAuth PKCE sign-in, which creates an API key for this environment's cloud speech.
/// The verifier and the key stay on the environment; clients only open the authorization URL.
pub(crate) struct OpenRouterSignIn {
    state: Mutex<SignInState>,
}

impl OpenRouterSignIn {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(SignInState {
                pending: IndexMap::new(),
                outcomes: IndexMap::new(),
            }),
        }
    }

    pub(crate) fn start(&self, base_url: &str, callback_url: Option<&str>, label: &str) -> Value {
        let now = Instant::now();
        let state = random_token(32);
        let verifier = random_token(64);
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));

        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.pending.retain(|_, entry| entry.expires_at > now);
            guard.outcomes.retain(|_, entry| entry.expires_at > now);
            while guard.pending.len() >= MAX_PENDING {
                guard.pending.shift_remove_index(0);
            }
            guard.pending.insert(
                state.clone(),
                PendingSignIn {
                    verifier,
                    expires_at: now + SIGN_IN_LIFETIME,
                },
            );
        }

        let auth_base = format!("{}{AUTHORIZE_PATH}", base_url.trim_end_matches('/'));
        let mut url = url::Url::parse(&auth_base)
            .unwrap_or_else(|_| url::Url::parse("https://openrouter.ai/auth").unwrap());
        {
            let mut pairs = url.query_pairs_mut();
            if let Some(callback) = callback_url {
                pairs.append_pair("callback_url", callback);
            }
            pairs.append_pair("code_challenge", &challenge);
            pairs.append_pair("code_challenge_method", "S256");
            pairs.append_pair("key_label", label);
            pairs.append_pair("state", &state);
        }

        json!({
            "authorizationUrl": url.to_string(),
            "state": state,
        })
    }

    pub(crate) async fn finish<F, Fut>(
        &self,
        http: &Client,
        base_url: &str,
        state: &str,
        code: &str,
        save_key: F,
    ) -> Result<(), OpenRouterSignInErrorReason>
    where
        F: FnOnce(String) -> Fut,
        Fut: Future<Output = Result<(), ()>>,
    {
        let (known, entry) = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let entry = guard.pending.shift_remove(state);
            (entry.is_some(), entry)
        };

        let result = self.exchange(http, base_url, entry, code, save_key).await;

        // A replayed or unknown state must not overwrite how the real sign-in ended.
        if known {
            let status = match result {
                Ok(()) => "signed-in",
                Err(reason) => reason.as_str(),
            };
            let now = Instant::now();
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.outcomes.retain(|_, entry| entry.expires_at > now);
            while guard.outcomes.len() >= MAX_OUTCOMES {
                guard.outcomes.shift_remove_index(0);
            }
            guard.outcomes.insert(
                state.to_owned(),
                FinishedSignIn {
                    status,
                    expires_at: now + SIGN_IN_LIFETIME,
                },
            );
        }

        result
    }

    async fn exchange<F, Fut>(
        &self,
        http: &Client,
        base_url: &str,
        entry: Option<PendingSignIn>,
        code: &str,
        save_key: F,
    ) -> Result<(), OpenRouterSignInErrorReason>
    where
        F: FnOnce(String) -> Fut,
        Fut: Future<Output = Result<(), ()>>,
    {
        let Some(entry) = entry.filter(|entry| entry.expires_at > Instant::now()) else {
            return Err(OpenRouterSignInErrorReason::Expired);
        };

        let exchange_url = format!("{}{EXCHANGE_PATH}", base_url.trim_end_matches('/'));
        let response = http
            .post(&exchange_url)
            .timeout(Duration::from_secs(30))
            .json(&json!({
                "code": code,
                "code_verifier": entry.verifier,
                "code_challenge_method": "S256",
            }))
            .send()
            .await
            .map_err(|_| OpenRouterSignInErrorReason::Unavailable)?;

        let status = response.status().as_u16();
        if status == 400 || status == 403 {
            return Err(OpenRouterSignInErrorReason::Rejected);
        }
        if !(200..300).contains(&status) {
            return Err(OpenRouterSignInErrorReason::Unavailable);
        }

        #[derive(Deserialize)]
        struct ExchangedKey {
            key: String,
        }
        let mut stream = response.bytes_stream();
        let mut body = Vec::new();
        while let Some(next) = stream.next().await {
            let chunk = next.map_err(|_| OpenRouterSignInErrorReason::Unavailable)?;
            if body.len().saturating_add(chunk.len()) > MAX_EXCHANGE_BODY_BYTES {
                return Err(OpenRouterSignInErrorReason::Unavailable);
            }
            body.extend_from_slice(&chunk);
        }
        let exchanged: ExchangedKey =
            serde_json::from_slice(&body).map_err(|_| OpenRouterSignInErrorReason::Unavailable)?;

        save_key(exchanged.key)
            .await
            .map_err(|()| OpenRouterSignInErrorReason::Unavailable)
    }

    pub(crate) fn status(&self, state: &str) -> &'static str {
        let now = Instant::now();
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .pending
            .get(state)
            .is_some_and(|entry| entry.expires_at > now)
        {
            return "pending";
        }
        guard
            .outcomes
            .get(state)
            .filter(|entry| entry.expires_at > now)
            .map_or("expired", |entry| entry.status)
    }
}

fn random_token(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    OsRng.fill_bytes(&mut buf);
    URL_SAFE_NO_PAD.encode(&buf)
}

/// OpenRouter returns only to https, or to this machine over http.
pub(crate) fn is_openrouter_callback(value: &str) -> bool {
    let Ok(url) = url::Url::parse(value) else {
        return false;
    };
    url.path() == OPENROUTER_CALLBACK_PATH
        && url.username().is_empty()
        && url.password().is_none()
        && (url.scheme() == "https"
            || (url.scheme() == "http" && url.host_str() == Some("localhost")))
}

fn escape_html(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' | '<' | '>' | '"' | '\'' => {
                out.push_str(&format!("&#{};", c as u32));
            }
            _ => out.push(c),
        }
    }
    out
}

pub(crate) fn sign_in_page(title: &str, detail: &str) -> String {
    format!(
        "<!doctype html><html><head><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><meta name=\"color-scheme\" content=\"light dark\"><title>T3 Code</title><style>body{{font-family:system-ui;display:grid;place-items:center;min-height:90vh;margin:0}}main{{max-width:360px;padding:32px}}h1{{font-size:24px}}p{{line-height:1.6;opacity:.7}}</style></head><body><main><h1>{}</h1><p>{}</p></main></body></html>",
        escape_html(title),
        escape_html(detail)
    )
}

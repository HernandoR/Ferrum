//! Browser handoff for CLI-owned accounts. The destination Codex process holds
//! the verifier and exchanges the code. The primary never reads a CLI home.
use super::flow::{Callback, Controller, SetupError};
use axum::{extract::RawQuery, http::StatusCode, routing::get, Router};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use url::Url;

fn invalid() -> SetupError {
    SetupError::new(
        "handoff",
        "Invalid or expired Codex browser authorization. Start again.",
    )
}

fn single(url: &Url, key: &str) -> Option<String> {
    let mut values = url.query_pairs().filter(|(k, _)| k == key);
    let (_, v) = values.next()?;
    (!v.is_empty() && values.next().is_none()).then(|| v.into_owned())
}

#[derive(Clone)]
struct Redirect {
    port: u16,
    state: String,
}

enum BrowserResponse {
    Authorized(Url),
    Denied,
}

impl Redirect {
    fn parse(link: &str) -> Option<Self> {
        let url = Url::parse(link).ok()?;
        let state = single(&url, "state")?;
        if link.len() > 16384
            || url.origin().ascii_serialization() != "https://auth.openai.com"
            || !matches!(url.path(), "/oauth/authorize" | "/api/accounts/authorize")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || single(&url, "response_type")? != "code"
            || single(&url, "code_challenge_method")? != "S256"
            || single(&url, "code_challenge")?.len() != 43
            || !(16..=256).contains(&state.len())
        {
            return None;
        }
        let redirect = single(&url, "redirect_uri")?;
        let port = redirect
            .strip_prefix("http://localhost:")
            .or_else(|| redirect.strip_prefix("http://127.0.0.1:"))?
            .strip_suffix("/auth/callback")?
            .parse::<u16>()
            .ok()?;
        // Codex uses 1455 and its fallback 1457. Fixtures bind ephemeral ports.
        (matches!(port, 1455 | 1457) || (cfg!(test) && port >= 1024))
            .then_some(Self { port, state })
    }

    fn callback(&self, query: &str) -> Option<BrowserResponse> {
        if query.len() > 16384 {
            return None;
        }
        // Never make a request to an address supplied by the importing client.
        let mut url = Url::parse(&format!("http://127.0.0.1:{}/auth/callback", self.port)).ok()?;
        url.set_query(Some(query));
        if single(&url, "state")? != self.state {
            return None;
        }
        if url.query_pairs().any(|(key, _)| key == "error") {
            let mut seen = std::collections::HashSet::new();
            return (single(&url, "error")? == "access_denied"
                && url
                    .query_pairs()
                    .all(|(key, _)| key != "code" && seen.insert(key)))
            .then_some(BrowserResponse::Denied);
        }
        let code = single(&url, "code")?;
        url.query_pairs_mut()
            .clear()
            .append_pair("state", &self.state)
            .append_pair("code", &code);
        Some(BrowserResponse::Authorized(url))
    }
}

pub(super) fn forward(link: &str) -> Result<Callback, SetupError> {
    let redirect = Redirect::parse(link).ok_or_else(invalid)?;
    let used = std::sync::atomic::AtomicBool::new(false);
    Ok(Arc::new(move |query| {
        let url = query
            .as_str()
            .and_then(|q| match redirect.callback(q)? {
                BrowserResponse::Authorized(url) => Some(url),
                BrowserResponse::Denied => None,
            })
            .filter(|_| !used.swap(true, std::sync::atomic::Ordering::AcqRel));
        Box::pin(async move {
            let url = url.ok_or_else(invalid)?;
            let client = reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(30))
                .build()
                .map_err(|_| invalid())?;
            let response = client
                .get(url.clone())
                .send()
                .await
                .map_err(|_| invalid())?;
            if !response.status().is_success() && !response.status().is_redirection() {
                return Err(invalid());
            }
            // Codex finishes its login on /success. Never follow arbitrary
            // redirects or forward the response's query string.
            if response.status().is_redirection()
                && response
                    .headers()
                    .get("location")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| url.join(v).ok())
                    .is_some_and(|next| {
                        next.path() == "/success"
                            && next.port() == url.port()
                            && matches!(next.host_str(), Some("localhost" | "127.0.0.1"))
                    })
            {
                client
                    .get(url.join("/success").map_err(|_| invalid())?)
                    .send()
                    .await
                    .map_err(|_| invalid())?;
            }
            Ok(())
        })
    }))
}

pub(super) async fn ready(
    controller: &Controller,
    owner: &str,
    id: &str,
    phase: &str,
) -> Result<Value, SetupError> {
    let mut watch = controller.watch();
    loop {
        let state = controller.view(owner, &watch.current);
        if state["flowId"] != id {
            return Err(invalid());
        }
        if state["phase"] == phase {
            return Ok(state);
        }
        if !matches!(
            state["phase"].as_str(),
            Some("starting" | "waiting" | "verifying")
        ) {
            return Err(SetupError::new(
                "handoff",
                state["message"].as_str().unwrap_or("Sign-in ended."),
            ));
        }
        watch.current = watch.changes.recv().await.map_err(|_| invalid())?;
    }
}

pub(super) async fn receive<F, Fut>(params: &Value, send: F) -> Result<Value, SetupError>
where
    F: Fn(Value) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let profile = &params["profile"];
    let id = profile["flowId"].as_str().ok_or_else(invalid)?;
    let link = profile["authorizationUrl"].as_str().ok_or_else(invalid)?;
    let redirect = Redirect::parse(link).ok_or_else(invalid)?;
    let listener = TcpListener::bind(("127.0.0.1", redirect.port))
        .await
        .map_err(|_| {
            SetupError::new(
                "handoff",
                "Codex sign-in port is busy on this computer. Close the other login and try again.",
            )
        })?;
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let app = Router::new().route(
        "/auth/callback",
        get(move |RawQuery(query): RawQuery| async move {
            match query.and_then(|q| redirect.callback(&q)) {
                Some(BrowserResponse::Authorized(url)) => {
                    let _ = tx.try_send(Ok(url.query().unwrap_or_default().to_owned()));
                    (StatusCode::OK, "Return to the app to finish signing in.")
                }
                Some(BrowserResponse::Denied) => {
                    let _ = tx.try_send(Err(SetupError::new(
                        "handoff",
                        "ChatGPT sign-in was declined. Start again to retry.",
                    )));
                    (StatusCode::OK, "Sign-in declined. Return to the app.")
                }
                None => (
                    StatusCode::BAD_REQUEST,
                    "Invalid sign-in response. Return to the app.",
                ),
            }
        }),
    );
    send(json!([{"phase":"auth","state":{
        "instanceId":params["instanceId"],"phase":"waiting","flowId":id,
        "authorizationUrl":link,"expiresAt":null,"message":null,"credentialOwner":"provider",
        "methods":[],"interaction":{"type":"browser","id":"browser","url":link,"requiresConsent":false,"acceptsCallback":false}
    }}])).await;
    let query = tokio::select! {
        _=axum::serve(listener,app)=>return Err(invalid()),
        query=rx.recv()=>query.ok_or_else(invalid)??,
        ()=tokio::time::sleep(Duration::from_secs(300))=>return Err(invalid()),
    };
    send(
        json!([{"phase":"finished","profile":{"kind":"codexCallback","flowId":id,"query":query}}]),
    )
    .await;
    Ok(Value::Null)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_or_foreign_denials_do_not_end_the_flow() {
        let redirect = Redirect {
            port: 1455,
            state: "expected".into(),
        };
        for query in [
            "error=access_denied",
            "state=foreign&error=access_denied",
            "state=expected&state=foreign&error=access_denied",
            "state=expected&error=access_denied&error=access_denied",
            "state=expected&error=access_denied&code=",
            "state=expected&error=access_denied&code=synthetic",
            "state=expected&error=access_denied&extra=a&extra=b",
            "state=expected&error=unexpected",
        ] {
            assert!(redirect.callback(query).is_none(), "{query}");
        }
    }

    #[tokio::test]
    async fn matching_denial_ends_the_listener_without_exporting_a_profile_or_provider_text() {
        let port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let link = format!("https://auth.openai.com/oauth/authorize?response_type=code&redirect_uri=http://127.0.0.1:{port}/auth/callback&state=abcdefghijklmnop&code_challenge_method=S256&code_challenge={}", "a".repeat(43));
        let params =
            json!({"instanceId":"codex","profile":{"flowId":"flow","authorizationUrl":link}});
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let listener = tokio::spawn(async move {
            receive(&params, |event| {
                tx.send(event).unwrap();
                async {}
            })
            .await
        });
        assert_eq!(rx.recv().await.unwrap()[0]["phase"], "auth");
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let response = client.get(format!("http://127.0.0.1:{port}/auth/callback?state=abcdefghijklmnop&error=access_denied&error_description=synthetic")).send().await.unwrap();
        assert!(response.status().is_success());
        assert!(!response.text().await.unwrap().contains("synthetic"));
        let error = tokio::time::timeout(Duration::from_secs(5), listener)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.operation, "handoff");
        assert!(error.detail.contains("declined"));
        assert!(!error.detail.contains("synthetic"));
        assert!(rx.recv().await.is_none());
    }
}

#![cfg(feature = "native")]

use axum::{
    body::Body,
    extract::Path,
    http::{Method, Request, StatusCode},
    routing::get,
    Json, Router,
};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use ed25519_dalek::{
    pkcs8::{spki::der::pem::LineEnding, EncodePrivateKey, EncodePublicKey},
    SigningKey,
};
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use rand::RngCore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use t3code_server::{relay_http, relay_service::RelayService};
use time::OffsetDateTime;
use tower::ServiceExt;
use uuid::Uuid;

// Ephemeral test-only RSA-2048 fixture keypair used to sign fake Clerk RS256 JWTs.
const TEST_CLERK_PRIVATE_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQC+aY/bogl50XMI
vHDUGFBbW5Kp/KVVRoYUBhoHwa+cFlnud/mK3R7fIpU9Oun3z68/X9GDhiKdRkzD
PtykmZ7mHNch7dkusDbpKDZ1l9jwioCLP1XLGVr6q3nV4iIMeP82JiFT0EqWwOsF
+tAxeuBIWYgZpLzRAa/Y7mDXXdzSJOjFcxLwOoHMDY2iWd+dIJWftpfjUqMzUSR2
ZPvKEHbs+H4eFojPxM8Mdrr0GFccHWsn+wYPh/cLd6YA3hoCYMFltatK6eMD0nS3
WWOnvx7hSKPnxIP2Om1YsYfOreAl6IyZANe9+wnAUxtuT5N3bkkvNgKEF06nISWv
72bo4PIvAgMBAAECggEAAPGKvDeAP7wi1EIvCDxrMRYdUOF5GFnTjLvtnxuOdb3/
MilpNzKD9uZ14pAiTWrk/BVO37jmdObaOPhglIxAkn6E98T1CQwbJjo0TKoGpRnv
4u0P5tbiNaR3ppnkS8b80d21cSsaGJAr9ga5eJeifROg3fNqqet8GsrTyN2ppBiG
0S61DFMz/AU1k6HYhv85qCwiMJJD+xWGy2A4LsJIOvea4TofWb7Urvllhn6eM2pB
51yF9MuddR4mag2hPZFDK+Mn+sJNt08GGoEBWzCAINh6GNuLNtZIaz4bOmQM6VVh
rzLOY5x/37RCUyG66bjHt8jNIg/2r94/9WzAlyGjiQKBgQD1VYO/+aRuiQfKk4rw
Y+5ComVRclKHIyIp1i7zkmmH488vUQtnmYRRZUyWpRM8UGXPrMrFzsT+Uq4t1Xr7
Nmzn+dSbWIB0Euv+df58qxUaohwMFZVAlWBbvar8bwtGvEWhY9HmFhYhcqT2p6Tm
yAEdNTRLMi1VMDb+85Hjo1/rhwKBgQDGsMmQcznS2DrakkAECyFNgOlrC5xahlhY
gV8GyQBawjKp7Btqtq6WrkyiOHVWzWrtMItzS+AH1NnSoNWl8GgOxmEgudY3HPKE
/KTgg81X0dBERo4ebxR+K//vAXxUAXOqtaYMhfgyP/rtJZvG0nzBSrn3YJ8ee97C
pAKRA1X+GQKBgFFRnhEVE27cFuwLycLyrLgDkifUCAzpFVretsNfpYE4fqVFbM1T
Mmu0cxV/9AdK8uRKdw/oAJ34E+n3WANKwACIa/Nt+23+E6FNxSPXpXAlibxrrwQw
PzdJgBKaUBeLMl1Tc/CbI4zErm9flCY25z+iMgo2wJX7HE+XtqTIs3OjAoGARe+c
QzgLtmdd7+lilwnD4x/pCUDA/CwllKGU7TJ66XdJlf4BeIJs2aToXIE67B7J8EsS
Crc+WANX2Ie8K/h+6BRzw60l9ag+xQiYkF5UPQEhKaccByJaOD8Mivge5wLLz964
X9gYELfsfuSp/EXCm9bNtoFQAM7hDenk7V4bOqECgYBAlv/iZ1awxlqNXIQptSTF
7r68mZiY4UGV6Veu39cOTHfUxphMEatAAFMoxzbjkb+kKmK1EFCere/9/sz/ykwM
xUSj9jx/ilQm1i9tQ6deFNdGDWqs5yj6yT8eUOB5iFeh73nbyIYkBghu+bNQqig4
zJx+zzQQs5RHBozgkjPLjQ==
-----END PRIVATE KEY-----";

const TEST_CLERK_PUBLIC_PEM: &str = "-----BEGIN PUBLIC KEY-----
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAvmmP26IJedFzCLxw1BhQ
W1uSqfylVUaGFAYaB8GvnBZZ7nf5it0e3yKVPTrp98+vP1/Rg4YinUZMwz7cpJme
5hzXIe3ZLrA26Sg2dZfY8IqAiz9Vyxla+qt51eIiDHj/NiYhU9BKlsDrBfrQMXrg
SFmIGaS80QGv2O5g113c0iToxXMS8DqBzA2NolnfnSCVn7aX41KjM1EkdmT7yhB2
7Ph+HhaIz8TPDHa69BhXHB1rJ/sGD4f3C3emAN4aAmDBZbWrSunjA9J0t1ljp78e
4Uij58SD9jptWLGHzq3gJeiMmQDXvfsJwFMbbk+Td25JLzYChBdOpyElr+9m6ODy
LwIDAQAB
-----END PUBLIC KEY-----";

const RELAY_ISSUER: &str = "https://relay.example.test";
const CLERK_ISSUER: &str = "https://clerk.example.test";
const CLERK_AUD: &str = "t3-code-relay";
const TRACEPARENT: &str = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
const EXPECTED_TRACE_ID: &str = "0123456789abcdef0123456789abcdef";

static ENV_LOCK: Mutex<()> = Mutex::new(());

struct EdKeys {
    private_pem: String,
    public_pem: String,
}

fn gen_ed25519() -> EdKeys {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    let signing = SigningKey::from_bytes(&bytes);
    EdKeys {
        private_pem: signing
            .to_pkcs8_pem(LineEnding::LF)
            .unwrap()
            .as_str()
            .to_owned(),
        public_pem: signing
            .verifying_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap(),
    }
}

fn thumbprint(public_pem: &str) -> String {
    let body: String = public_pem
        .replace("-----BEGIN PUBLIC KEY-----", "")
        .replace("-----END PUBLIC KEY-----", "")
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    let der = STANDARD.decode(&body).unwrap();
    URL_SAFE_NO_PAD.encode(Sha256::digest(&der))
}

fn sign_ed(keys: &EdKeys, typ: &str, payload: &Value) -> String {
    let mut header = Header::new(Algorithm::EdDSA);
    header.typ = Some(typ.to_owned());
    encode(
        &header,
        payload,
        &EncodingKey::from_ed_pem(keys.private_pem.as_bytes()).unwrap(),
    )
    .unwrap()
}

fn sign_clerk_jwt(sub: &str, email: Option<&str>) -> String {
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let mut claims = json!({
        "iss": CLERK_ISSUER,
        "aud": CLERK_AUD,
        "sub": sub,
        "iat": now,
        "exp": now + 600,
    });
    if let Some(email) = email {
        claims["email"] = json!(email);
        claims["email_verified"] = json!(true);
    }
    let mut header = Header::new(Algorithm::RS256);
    header.typ = Some("JWT".to_owned());
    encode(
        &header,
        &claims,
        &EncodingKey::from_rsa_pem(TEST_CLERK_PRIVATE_PEM.as_bytes()).unwrap(),
    )
    .unwrap()
}

fn open_relay(
    dir: &std::path::Path,
    mint: &EdKeys,
    clerk_api: Option<(&str, &str)>,
) -> RelayService {
    let _guard = ENV_LOCK.lock().unwrap();
    let vars = [
        ("RELAY_ISSUER", Some(RELAY_ISSUER)),
        ("CLERK_ISSUER", Some(CLERK_ISSUER)),
        ("CLERK_JWT_AUDIENCE", Some(CLERK_AUD)),
        ("CLERK_JWT_KEY", Some(TEST_CLERK_PUBLIC_PEM)),
        ("CLOUD_MINT_PUBLIC_KEY", Some(mint.public_pem.as_str())),
        ("CLOUD_MINT_PRIVATE_KEY", Some(mint.private_pem.as_str())),
        ("CLERK_SECRET_KEY", clerk_api.map(|(secret, _)| secret)),
        ("CLERK_API_URL", clerk_api.map(|(_, url)| url)),
    ];
    let previous: Vec<_> = vars
        .iter()
        .map(|(k, _)| (*k, std::env::var_os(k)))
        .collect();
    for (k, v) in vars {
        match v {
            Some(val) => std::env::set_var(k, val),
            None => std::env::remove_var(k),
        }
    }
    let relay = RelayService::open(dir, "127.0.0.1:0".parse().unwrap()).unwrap();
    for (k, prev) in previous {
        match prev {
            Some(val) => std::env::set_var(k, val),
            None => std::env::remove_var(k),
        }
    }
    relay
}

fn create_proof(keys: &EdKeys, env_id: &str, address: &str, managed: bool) -> String {
    let iat = OffsetDateTime::now_utc().unix_timestamp();
    sign_ed(
        keys,
        "t3-env-host-request+jwt",
        &json!({
            "iss": format!("t3-env:{env_id}"),
            "aud": RELAY_ISSUER,
            "sub": env_id,
            "jti": Uuid::new_v4(),
            "iat": iat,
            "exp": iat + 300,
            "environmentId": env_id,
            "environmentPublicKey": keys.public_pem,
            "action": "create",
            "address": address,
            "managedTunnelsEnabled": managed,
            "reported": {
                "hostName": "build-box",
                "platform": "linux",
                "arch": "x64",
                "version": "0.1.15"
            }
        }),
    )
}

fn action_proof(keys: &EdKeys, env_id: &str, request_id: &str, action: &str) -> String {
    let iat = OffsetDateTime::now_utc().unix_timestamp();
    sign_ed(
        keys,
        "t3-env-host-request+jwt",
        &json!({
            "iss": format!("t3-env:{env_id}"),
            "aud": RELAY_ISSUER,
            "sub": env_id,
            "jti": Uuid::new_v4(),
            "iat": iat,
            "exp": iat + 300,
            "environmentId": env_id,
            "environmentPublicKey": keys.public_pem,
            "action": action,
            "requestId": request_id,
        }),
    )
}

fn link_proof(keys: &EdKeys, env_id: &str, challenge: &str, managed: bool) -> String {
    let iat = OffsetDateTime::now_utc().unix_timestamp();
    let scopes = if managed {
        json!(["agent_activity_notifications", "managed_tunnels"])
    } else {
        json!(["agent_activity_notifications"])
    };
    sign_ed(
        keys,
        "t3-env-link+jwt",
        &json!({
            "iss": format!("t3-env:{env_id}"),
            "aud": RELAY_ISSUER,
            "sub": env_id,
            "jti": Uuid::new_v4(),
            "iat": iat,
            "exp": iat + 300,
            "environmentId": env_id,
            "environmentPublicKey": keys.public_pem,
            "challenge": challenge,
            "descriptor": {
                "environmentId": env_id,
                "label": "build-box",
                "platform": { "os": "linux", "arch": "x64" },
                "serverVersion": "0.1.15",
                "capabilities": { "repositoryIdentity": true }
            },
            "endpoint": {
                "httpBaseUrl": "https://host.example.test",
                "wsBaseUrl": "wss://host.example.test",
                "providerKind": "manual"
            },
            "origin": { "localHttpHost": "127.0.0.1", "localHttpPort": 3773 },
            "scopes": scopes,
        }),
    )
}

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, Option<Value>) {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("traceparent", TRACEPARENT);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = match body {
        Some(v) => builder
            .header("content-type", "application/json")
            .body(Body::from(v.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let response = app.clone().oneshot(req).await.unwrap();
    let status = response.status();
    let resp_headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json = if bytes.is_empty() {
        None
    } else {
        Some(serde_json::from_slice(&bytes).unwrap())
    };
    (status, resp_headers, json)
}

#[tokio::test]
async fn full_host_request_lifecycle_and_headers() {
    let dir = tempfile::tempdir().unwrap();
    let mint = gen_ed25519();
    let host = gen_ed25519();
    let host_thumb = thumbprint(&host.public_pem);
    let relay = open_relay(dir.path(), &mint, None);
    let app = relay_http::router(relay);

    // 1. Host creates a request (unauthenticated; authenticated by host-signed JWT).
    let (status, headers, body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[],
        Some(json!({ "proof": create_proof(&host, "env-host-1", "Theo@Example.com", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get("cache-control").unwrap(), "no-store");
    assert_eq!(headers.get("pragma").unwrap(), "no-cache");
    let created = body.unwrap();
    let request_id = created["requestId"].as_str().unwrap().to_owned();
    assert!(request_id.starts_with("hr_"));
    assert_eq!(created["status"], "pending");
    assert!(created["challenge"].is_null());

    // 2. Host polls while pending -> no challenge yet.
    let (status, headers, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/poll"),
        &[],
        Some(json!({ "proof": action_proof(&host, "env-host-1", &request_id, "poll") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get("cache-control").unwrap(), "no-store");
    let polled = body.unwrap();
    assert_eq!(polled["status"], "pending");
    assert!(polled["challenge"].is_null());

    // 3. Client lists requests (requires Clerk Bearer).
    let (status, _, body) = send(&app, Method::GET, "/v1/client/host-requests", &[], None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        body.unwrap(),
        json!({
            "_tag": "RelayAuthInvalidError",
            "code": "auth_invalid",
            "reason": "invalid_bearer",
            "traceId": EXPECTED_TRACE_ID,
        })
    );

    let owner_auth = format!(
        "Bearer {}",
        sign_clerk_jwt("user_owner", Some("theo@example.com"))
    );
    let stranger_auth = format!(
        "Bearer {}",
        sign_clerk_jwt("user_stranger", Some("stranger@example.com"))
    );

    let (status, headers, body) = send(
        &app,
        Method::GET,
        "/v1/client/host-requests",
        &[("authorization", &stranger_auth)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers.get("cache-control").is_none());
    assert_eq!(body.unwrap(), json!({ "requests": [] }));

    let (status, _, body) = send(
        &app,
        Method::GET,
        "/v1/client/host-requests",
        &[("authorization", &owner_auth)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let listed = body.unwrap();
    let reqs = listed["requests"].as_array().unwrap();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0]["requestId"], request_id);
    assert_eq!(reqs[0]["status"], "pending");
    assert_eq!(reqs[0]["environmentId"], "env-host-1");
    assert_eq!(reqs[0]["hostKeyThumbprint"], host_thumb);
    assert_eq!(reqs[0]["managedTunnelsEnabled"], false);
    assert_eq!(reqs[0]["reported"]["hostName"], "build-box");
    assert!(reqs[0]["observed"].is_null());
    assert!(reqs[0]["decidedAt"].is_null());

    // 4. Stranger cannot approve or reject (returns 404).
    for (path, payload) in [
        (
            format!("/v1/client/host-requests/{request_id}/approve"),
            Some(json!({ "hostKeyThumbprint": host_thumb })),
        ),
        (
            format!("/v1/client/host-requests/{request_id}/reject"),
            None,
        ),
    ] {
        let (status, _, body) = send(
            &app,
            Method::POST,
            &path,
            &[("authorization", &stranger_auth)],
            payload,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            body.unwrap(),
            json!({
                "_tag": "RelayHostRequestNotFoundError",
                "code": "host_request_not_found",
                "traceId": EXPECTED_TRACE_ID,
            })
        );
    }

    // 5. Owner approves with matching hostKeyThumbprint.
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/client/host-requests/{request_id}/approve"),
        &[("authorization", &owner_auth)],
        Some(json!({ "hostKeyThumbprint": host_thumb })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let approved = body.unwrap();
    assert_eq!(approved["status"], "approved");
    assert!(approved["decidedAt"].is_string());

    // Double-approve conflicts with status="approved".
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/client/host-requests/{request_id}/approve"),
        &[("authorization", &owner_auth)],
        Some(json!({ "hostKeyThumbprint": host_thumb })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body.unwrap(),
        json!({
            "_tag": "RelayHostRequestConflictError",
            "code": "host_request_conflict",
            "status": "approved",
            "traceId": EXPECTED_TRACE_ID,
        })
    );

    // 6. Host polls while approved -> receives a link challenge.
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/poll"),
        &[],
        Some(json!({ "proof": action_proof(&host, "env-host-1", &request_id, "poll") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let polled = body.unwrap();
    assert_eq!(polled["status"], "approved");
    let challenge = polled["challenge"].as_str().unwrap().to_owned();

    // 7. Host claims approval via /link.
    let (status, headers, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/link"),
        &[],
        Some(json!({ "proof": link_proof(&host, "env-host-1", &challenge, false) })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get("cache-control").unwrap(), "no-store");
    assert_eq!(headers.get("pragma").unwrap(), "no-cache");
    let linked = body.unwrap();
    assert_eq!(linked["ok"], true);
    assert_eq!(linked["cloudUserId"], "user_owner");
    assert_eq!(linked["environmentId"], "env-host-1");
    assert_eq!(linked["relayIssuer"], RELAY_ISSUER);
    assert_eq!(linked["cloudMintPublicKey"], mint.public_pem);
    let env_cred = linked["environmentCredential"].as_str().unwrap().to_owned();

    // Returned environment credential actually authenticates environment endpoints!
    let env_auth = format!("Bearer {env_cred}");
    let (status, _, body) = send(
        &app,
        Method::POST,
        "/v1/environments/env-host-1/link-preferences",
        &[("authorization", &env_auth)],
        Some(json!({ "holdWebhooksWhileOffline": true })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.unwrap(), json!({ "holdWebhooksWhileOffline": true }));

    // Post-link poll returns linked with null challenge; relink returns 409; list is empty.
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/poll"),
        &[],
        Some(json!({ "proof": action_proof(&host, "env-host-1", &request_id, "poll") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.unwrap()["challenge"], Value::Null);

    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/link"),
        &[],
        Some(json!({ "proof": link_proof(&host, "env-host-1", &challenge, false) })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body.unwrap()["status"], "linked");

    let (status, _, body) = send(
        &app,
        Method::GET,
        "/v1/client/host-requests",
        &[("authorization", &owner_auth)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.unwrap(), json!({ "requests": [] }));
}

#[tokio::test]
async fn validation_key_substitution_replay_cancel_reject_and_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let mint = gen_ed25519();
    let host = gen_ed25519();
    let attacker = gen_ed25519();
    let host_thumb = thumbprint(&host.public_pem);
    let attacker_thumb = thumbprint(&attacker.public_pem);
    let owner_auth = format!(
        "Bearer {}",
        sign_clerk_jwt("user_owner", Some("theo@example.com"))
    );

    let relay = open_relay(dir.path(), &mint, None);
    let app = relay_http::router(relay);

    // Invalid address -> 400 invalid_address.
    let (status, _, body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[],
        Some(json!({ "proof": create_proof(&host, "env-1", "not-an-email", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body.unwrap()["reason"], "invalid_address");

    // Malformed proof -> 400 invalid_proof.
    let (status, _, body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[],
        Some(json!({ "proof": "not.a.jwt" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body.unwrap()["reason"], "invalid_proof");

    // Invalid requestId path param -> 400.
    let (status, _, _) = send(
        &app,
        Method::POST,
        "/v1/host-requests/bad_id/poll",
        &[],
        Some(json!({ "proof": "ignored" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Create a valid request and test replay rejection on create proof.
    let proof = create_proof(&host, "env-1", "theo@example.com", false);
    let (status, _, body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[],
        Some(json!({ "proof": proof })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let request_id = body.unwrap()["requestId"].as_str().unwrap().to_owned();

    let (status, _, body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[],
        Some(json!({ "proof": proof })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body.unwrap()["reason"], "invalid_proof");

    // Approve with wrong thumbprint -> 400 key_mismatch.
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/client/host-requests/{request_id}/approve"),
        &[("authorization", &owner_auth)],
        Some(json!({ "hostKeyThumbprint": attacker_thumb })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body.unwrap()["reason"], "key_mismatch");

    // Attacker poll fails with invalid_proof; valid poll cannot be replayed; wrong action rejected.
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/poll"),
        &[],
        Some(json!({ "proof": action_proof(&attacker, "env-1", &request_id, "poll") })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body.unwrap()["reason"], "invalid_proof");

    let poll_jwt = action_proof(&host, "env-1", &request_id, "poll");
    let (status, _, _) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/poll"),
        &[],
        Some(json!({ "proof": poll_jwt })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/poll"),
        &[],
        Some(json!({ "proof": poll_jwt })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body.unwrap()["reason"], "invalid_proof");

    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/cancel"),
        &[],
        Some(json!({ "proof": action_proof(&host, "env-1", &request_id, "poll") })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body.unwrap()["reason"], "invalid_proof");

    // Link on pending request -> 409 status="pending".
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/link"),
        &[],
        Some(json!({ "proof": link_proof(&host, "env-1", "unused", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body.unwrap()["status"], "pending");

    // Approve, then verify attacker link and bad challenge do NOT burn approval!
    let (status, _, _) = send(
        &app,
        Method::POST,
        &format!("/v1/client/host-requests/{request_id}/approve"),
        &[("authorization", &owner_auth)],
        Some(json!({ "hostKeyThumbprint": host_thumb })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/poll"),
        &[],
        Some(json!({ "proof": action_proof(&host, "env-1", &request_id, "poll") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let challenge = body.unwrap()["challenge"].as_str().unwrap().to_owned();

    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/link"),
        &[],
        Some(json!({ "proof": link_proof(&attacker, "env-1", &challenge, false) })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body.unwrap()["reason"], "key_mismatch");

    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/link"),
        &[],
        Some(json!({ "proof": link_proof(&host, "env-1", "not-a-challenge", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body.unwrap()["reason"], "invalid_proof");

    // Reopen SQLite database from disk to verify persistence, then reject the unclaimed approval.
    drop(app);
    let relay2 = open_relay(dir.path(), &mint, None);
    let app2 = relay_http::router(relay2);

    let (status, _, body) = send(
        &app2,
        Method::POST,
        &format!("/v1/client/host-requests/{request_id}/reject"),
        &[("authorization", &owner_auth)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.unwrap()["status"], "rejected");

    let (status, _, body) = send(
        &app2,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/poll"),
        &[],
        Some(json!({ "proof": action_proof(&host, "env-1", &request_id, "poll") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let polled = body.unwrap();
    assert_eq!(polled["status"], "rejected");
    assert!(polled["challenge"].is_null());

    // Cancel workflow + idempotency on terminal row + late approve returns 409.
    let (status, _, body) = send(
        &app2,
        Method::POST,
        "/v1/host-requests",
        &[],
        Some(json!({ "proof": create_proof(&host, "env-1", "theo@example.com", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let cancel_id = body.unwrap()["requestId"].as_str().unwrap().to_owned();

    let (status, headers, body) = send(
        &app2,
        Method::POST,
        &format!("/v1/host-requests/{cancel_id}/cancel"),
        &[],
        Some(json!({ "proof": action_proof(&host, "env-1", &cancel_id, "cancel") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers.get("cache-control").is_none());
    assert_eq!(body.unwrap()["status"], "cancelled");

    // Second cancel stays 200 with status="cancelled".
    let (status, _, body) = send(
        &app2,
        Method::POST,
        &format!("/v1/host-requests/{cancel_id}/cancel"),
        &[],
        Some(json!({ "proof": action_proof(&host, "env-1", &cancel_id, "cancel") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.unwrap()["status"], "cancelled");

    // Late approve on cancelled returns 409 status="cancelled".
    let (status, _, body) = send(
        &app2,
        Method::POST,
        &format!("/v1/client/host-requests/{cancel_id}/approve"),
        &[("authorization", &owner_auth)],
        Some(json!({ "hostKeyThumbprint": host_thumb })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body.unwrap()["status"], "cancelled");
}

#[tokio::test]
async fn dedupe_replacement_pending_cap_and_ip_rate_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mint = gen_ed25519();
    let host = gen_ed25519();
    let relay = open_relay(dir.path(), &mint, None);
    let app = relay_http::router(relay);

    // Identical retry reuses requestId.
    let (status, _, body1) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[("cf-connecting-ip", "198.51.100.1")],
        Some(json!({ "proof": create_proof(&host, "env-1", "theo@example.com", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let first_id = body1.unwrap()["requestId"].as_str().unwrap().to_owned();

    let (status, _, body2) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[("cf-connecting-ip", "198.51.100.1")],
        Some(json!({ "proof": create_proof(&host, "env-1", "THEO@EXAMPLE.COM", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body2.unwrap()["requestId"], first_id);

    // Changing address cancels the previous request and creates a new one.
    let (status, _, body3) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[("cf-connecting-ip", "198.51.100.2")],
        Some(json!({ "proof": create_proof(&host, "env-1", "other@example.com", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let second_id = body3.unwrap()["requestId"].as_str().unwrap().to_owned();
    assert_ne!(second_id, first_id);

    let (status, _, polled_first) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{first_id}/poll"),
        &[],
        Some(json!({ "proof": action_proof(&host, "env-1", &first_id, "poll") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(polled_first.unwrap()["status"], "cancelled");

    // Fill 10 pending requests for theo@example.com from distinct keys.
    for i in 0..10 {
        let other_host = gen_ed25519();
        let ip = format!("198.51.100.{}", 10 + i);
        let (status, _, _) = send(
            &app,
            Method::POST,
            "/v1/host-requests",
            &[("cf-connecting-ip", &ip)],
            Some(json!({ "proof": create_proof(&other_host, &format!("env-cap-{i}"), "theo@example.com", false) })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    // 11th pending request for theo@example.com is rate-limited (429, no retry-after),
    // and leaves `host`'s existing request for other@example.com untouched.
    let (status, headers, body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[("cf-connecting-ip", "198.51.100.99")],
        Some(json!({ "proof": create_proof(&host, "env-1", "theo@example.com", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert!(headers.get("retry-after").is_none());
    assert_eq!(
        body.unwrap(),
        json!({
            "_tag": "RelayHostRequestRateLimitedError",
            "code": "host_request_rate_limited",
            "traceId": EXPECTED_TRACE_ID,
        })
    );

    let (status, _, polled_second) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{second_id}/poll"),
        &[],
        Some(json!({ "proof": action_proof(&host, "env-1", &second_id, "poll") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(polled_second.unwrap()["status"], "pending");

    // Per-IP create rate limit (20 per 60s) fires BEFORE proof verification and sets retry-after.
    for _ in 0..20 {
        let (status, _, _) = send(
            &app,
            Method::POST,
            "/v1/host-requests",
            &[("cf-connecting-ip", "203.0.113.10")],
            Some(json!({ "proof": "unverified-proof" })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    let (status, headers, body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[("cf-connecting-ip", "203.0.113.10")],
        Some(json!({ "proof": "unverified-proof" })),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(headers.get("retry-after").unwrap(), "60");
    assert_eq!(body.unwrap()["code"], "host_request_rate_limited");
}

#[tokio::test]
async fn clerk_backend_directory_lookup_and_upstream_errors() {
    let fail_clerk = Arc::new(AtomicBool::new(false));
    let fail_flag = fail_clerk.clone();
    let seen_paths = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_paths_handler = seen_paths.clone();
    let clerk_app = Router::new().route(
        "/v1/users/:userId",
        get(move |uri: axum::http::Uri, Path(user_id): Path<String>| {
            let fail_flag = fail_flag.clone();
            let seen_paths_handler = seen_paths_handler.clone();
            async move {
                seen_paths_handler.lock().unwrap().push(uri.path().to_owned());
                if fail_flag.load(Ordering::Relaxed) {
                    return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({})));
                }
                let emails = if user_id == "user_owner" {
                    json!([
                        { "email_address": "verified@example.com", "verification": { "status": "verified" } },
                        { "email_address": "unverified@example.com", "verification": { "status": "unverified" } }
                    ])
                } else {
                    json!([])
                };
                (
                    StatusCode::OK,
                    Json(json!({ "id": user_id, "email_addresses": emails })),
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let clerk_addr = listener.local_addr().unwrap();
    let clerk_server = tokio::spawn(async move {
        axum::serve(listener, clerk_app).await.unwrap();
    });

    let dir = tempfile::tempdir().unwrap();
    let mint = gen_ed25519();
    let host_verified = gen_ed25519();
    let host_unverified = gen_ed25519();
    let clerk_url = format!("http://{clerk_addr}");
    let relay = open_relay(dir.path(), &mint, Some(("sk_test_secret", &clerk_url)));
    let app = relay_http::router(relay);

    let (status, _, v_body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[],
        Some(json!({ "proof": create_proof(&host_verified, "env-v", "verified@example.com", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let verified_req_id = v_body.unwrap()["requestId"].as_str().unwrap().to_owned();

    let (status, _, u_body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[],
        Some(json!({ "proof": create_proof(&host_unverified, "env-u", "unverified@example.com", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let unverified_req_id = u_body.unwrap()["requestId"].as_str().unwrap().to_owned();

    // Token has NO email claims; Clerk Backend API supplies ONLY verified@example.com.
    let owner_auth = format!("Bearer {}", sign_clerk_jwt("user_owner", None));
    let (status, _, body) = send(
        &app,
        Method::GET,
        "/v1/client/host-requests",
        &[("authorization", &owner_auth)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let listed = body.unwrap();
    let reqs = listed["requests"].as_array().unwrap();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0]["requestId"], verified_req_id);

    // Unverified address request is hidden (404).
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/client/host-requests/{unverified_req_id}/reject"),
        &[("authorization", &owner_auth)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body.unwrap()["code"], "host_request_not_found");

    // When Clerk API fails -> 500 upstream_unavailable on list/approve/reject for existing request,
    // while unknown requestId still returns 404 without hitting Clerk.
    fail_clerk.store(true, Ordering::Relaxed);
    let (status, _, body) = send(
        &app,
        Method::GET,
        "/v1/client/host-requests",
        &[("authorization", &owner_auth)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        body.unwrap(),
        json!({
            "_tag": "RelayInternalError",
            "code": "internal_error",
            "reason": "upstream_unavailable",
            "traceId": EXPECTED_TRACE_ID,
        })
    );

    let (status, _, body) = send(
        &app,
        Method::POST,
        "/v1/client/host-requests/hr_aaaaaaaaaaaaaaaa/reject",
        &[("authorization", &owner_auth)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body.unwrap()["code"], "host_request_not_found");

    // Verify Clerk user IDs keep underscores unencoded in the raw request path.
    let recorded_paths = seen_paths.lock().unwrap().clone();
    assert!(
        !recorded_paths.is_empty()
            && recorded_paths
                .iter()
                .all(|path| path == "/v1/users/user_owner"),
        "expected unencoded /v1/users/user_owner paths, got {recorded_paths:?}"
    );

    clerk_server.abort();
}

fn sign_clerk_jwt_with_email_verified(
    sub: &str,
    email: &str,
    email_verified: Option<Value>,
) -> String {
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let mut claims = json!({
        "iss": CLERK_ISSUER,
        "aud": CLERK_AUD,
        "sub": sub,
        "iat": now,
        "exp": now + 600,
        "email": email,
    });
    if let Some(flag) = email_verified {
        claims["email_verified"] = flag;
    }
    let mut header = Header::new(Algorithm::RS256);
    header.typ = Some("JWT".to_owned());
    encode(
        &header,
        &claims,
        &EncodingKey::from_rsa_pem(TEST_CLERK_PRIVATE_PEM.as_bytes()).unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn standalone_jwt_email_verified_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let mint = gen_ed25519();
    let host = gen_ed25519();
    let host_thumb = thumbprint(&host.public_pem);
    let relay = open_relay(dir.path(), &mint, None);
    let app = relay_http::router(relay);

    let (status, _, body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[],
        Some(json!({ "proof": create_proof(&host, "env-verify", "theo@example.com", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let request_id = body.unwrap()["requestId"].as_str().unwrap().to_owned();

    // Missing, null, false, and non-boolean "true" must all be denied access.
    for flag in [
        None,
        Some(Value::Null),
        Some(json!(false)),
        Some(json!("true")),
    ] {
        let auth = format!(
            "Bearer {}",
            sign_clerk_jwt_with_email_verified("user_owner", "theo@example.com", flag)
        );
        let (status, _, body) = send(
            &app,
            Method::GET,
            "/v1/client/host-requests",
            &[("authorization", &auth)],
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.unwrap(), json!({ "requests": [] }));

        let (status, _, body) = send(
            &app,
            Method::POST,
            &format!("/v1/client/host-requests/{request_id}/approve"),
            &[("authorization", &auth)],
            Some(json!({ "hostKeyThumbprint": host_thumb })),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body.unwrap()["code"], "host_request_not_found");

        let (status, _, body) = send(
            &app,
            Method::POST,
            &format!("/v1/client/host-requests/{request_id}/reject"),
            &[("authorization", &auth)],
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body.unwrap()["code"], "host_request_not_found");
    }

    // Explicit `email_verified: true` succeeds.
    let verified_auth = format!(
        "Bearer {}",
        sign_clerk_jwt_with_email_verified("user_owner", "theo@example.com", Some(json!(true)))
    );
    let (status, _, body) = send(
        &app,
        Method::GET,
        "/v1/client/host-requests",
        &[("authorization", &verified_auth)],
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.unwrap()["requests"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn forward_clock_skew_escaped_pem_and_padded_proofs_succeed_without_burning_approval() {
    let dir = tempfile::tempdir().unwrap();
    let mint = gen_ed25519();
    let host = gen_ed25519();
    let host_thumb = thumbprint(&host.public_pem);
    let escaped_pem = host.public_pem.replace('\n', "\\n");
    let owner_auth = format!(
        "Bearer {}",
        sign_clerk_jwt("user_owner", Some("theo@example.com"))
    );
    let relay = open_relay(dir.path(), &mint, None);
    let app = relay_http::router(relay);

    let now = OffsetDateTime::now_utc().unix_timestamp();
    // Create with 30s forward clock skew, escaped-\n PEM, and whitespace-padded proof.
    let skewed_create = sign_ed(
        &host,
        "t3-env-host-request+jwt",
        &json!({
            "iss": "t3-env:env-skew",
            "aud": RELAY_ISSUER,
            "sub": "env-skew",
            "jti": Uuid::new_v4(),
            "iat": now + 30,
            "exp": now + 330,
            "environmentId": "env-skew",
            "environmentPublicKey": escaped_pem,
            "action": "create",
            "address": "theo@example.com",
            "managedTunnelsEnabled": false,
            "reported": {
                "hostName": "skew-box",
                "platform": "linux",
                "arch": "x64",
                "version": "0.1.15"
            }
        }),
    );
    let (status, _, body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[],
        Some(json!({ "proof": format!("  {skewed_create}\n\t ") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let request_id = body.unwrap()["requestId"].as_str().unwrap().to_owned();

    // Approve request.
    let (status, _, _) = send(
        &app,
        Method::POST,
        &format!("/v1/client/host-requests/{request_id}/approve"),
        &[("authorization", &owner_auth)],
        Some(json!({ "hostKeyThumbprint": host_thumb })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Poll with whitespace-padded proof and 30s forward clock skew.
    let skewed_poll = sign_ed(
        &host,
        "t3-env-host-request+jwt",
        &json!({
            "iss": "t3-env:env-skew",
            "aud": RELAY_ISSUER,
            "sub": "env-skew",
            "jti": Uuid::new_v4(),
            "iat": now + 30,
            "exp": now + 330,
            "environmentId": "env-skew",
            "environmentPublicKey": escaped_pem,
            "action": "poll",
            "requestId": request_id,
        }),
    );
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/poll"),
        &[],
        Some(json!({ "proof": format!("\n {skewed_poll}  ") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let challenge = body.unwrap()["challenge"].as_str().unwrap().to_owned();

    // An expired link proof within 60s clock tolerance must fail with 401 WITHOUT burning approval.
    let expired_link = sign_ed(
        &host,
        "t3-env-link+jwt",
        &json!({
            "iss": "t3-env:env-skew",
            "aud": RELAY_ISSUER,
            "sub": "env-skew",
            "jti": Uuid::new_v4(),
            "iat": now - 120,
            "exp": now - 10,
            "environmentId": "env-skew",
            "environmentPublicKey": escaped_pem,
            "challenge": challenge,
            "descriptor": {
                "environmentId": "env-skew",
                "label": "skew-box",
                "platform": { "os": "linux", "arch": "x64" },
                "serverVersion": "0.1.15",
                "capabilities": { "repositoryIdentity": true }
            },
            "endpoint": {
                "httpBaseUrl": "https://host.example.test",
                "wsBaseUrl": "wss://host.example.test",
                "providerKind": "manual"
            },
            "origin": { "localHttpHost": "127.0.0.1", "localHttpPort": 3773 },
            "scopes": ["agent_activity_notifications"],
        }),
    );
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/link"),
        &[],
        Some(json!({ "proof": expired_link })),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body.unwrap()["code"], "environment_link_proof_expired");

    // Link with 30s forward clock skew, escaped-\n PEM, and whitespace-padded proof succeeds!
    let skewed_link = sign_ed(
        &host,
        "t3-env-link+jwt",
        &json!({
            "iss": "t3-env:env-skew",
            "aud": RELAY_ISSUER,
            "sub": "env-skew",
            "jti": Uuid::new_v4(),
            "iat": now + 30,
            "exp": now + 330,
            "environmentId": "env-skew",
            "environmentPublicKey": escaped_pem,
            "challenge": challenge,
            "descriptor": {
                "environmentId": "env-skew",
                "label": "skew-box",
                "platform": { "os": "linux", "arch": "x64" },
                "serverVersion": "0.1.15",
                "capabilities": { "repositoryIdentity": true }
            },
            "endpoint": {
                "httpBaseUrl": "https://host.example.test",
                "wsBaseUrl": "wss://host.example.test",
                "providerKind": "manual"
            },
            "origin": { "localHttpHost": "127.0.0.1", "localHttpPort": 3773 },
            "scopes": ["agent_activity_notifications"],
        }),
    );
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{request_id}/link"),
        &[],
        Some(json!({ "proof": format!(" \t{skewed_link}\n ") })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let linked = body.unwrap();
    assert_eq!(linked["ok"], true);
    assert_eq!(linked["environmentId"], "env-skew");
    let env_cred = linked["environmentCredential"].as_str().unwrap().to_owned();
    let env_auth = format!("Bearer {env_cred}");

    // Post-link environment-signed activity publish and tunnel recovery must succeed
    // with the stored (normalized) key even though linking used an escaped-\n PEM.
    let activity_state = json!({
        "environmentId": "env-skew",
        "threadId": "thread-1",
        "projectTitle": "Project",
        "threadTitle": "Thread",
        "phase": "running",
        "headline": "Working",
        "modelTitle": "Model",
        "updatedAt": "2026-12-08T17:00:00.000Z",
        "deepLink": "/thread/thread-1"
    });
    let activity_proof = sign_ed(
        &host,
        "t3-env-activity+jwt",
        &json!({
            "iss": "t3-env:env-skew",
            "aud": RELAY_ISSUER,
            "sub": "env-skew",
            "jti": Uuid::new_v4(),
            "iat": now,
            "exp": now + 120,
            "environmentId": "env-skew",
            "threadId": "thread-1",
            "state": activity_state,
        }),
    );
    let (status, _, body) = send(
        &app,
        Method::POST,
        "/v1/environments/env-skew/threads/thread-1/agent-activity",
        &[("authorization", &env_auth)],
        Some(json!({ "state": activity_state, "proof": activity_proof })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.unwrap(), json!({ "ok": true, "deliveries": [] }));

    let recovery_proof = sign_ed(
        &host,
        "t3-env-managed-tunnel-recovery+jwt",
        &json!({
            "iss": "t3-env:env-skew",
            "aud": RELAY_ISSUER,
            "sub": "env-skew",
            "jti": Uuid::new_v4(),
            "iat": now,
            "exp": now + 120,
            "action": "recover",
            "environmentId": "env-skew",
            "cloudUserId": "user_owner",
            "origin": { "localHttpHost": "127.0.0.1", "localHttpPort": 3773 },
        }),
    );
    let (status, _, body) = send(
        &app,
        Method::POST,
        "/v1/environments/env-skew/tunnel",
        &[("authorization", &env_auth)],
        Some(json!({
            "cloudUserId": "user_owner",
            "origin": { "localHttpHost": "127.0.0.1", "localHttpPort": 3773 },
            "proof": recovery_proof,
        })),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body.unwrap()["reason"], "upstream_unavailable");

    // Cancel also trims padded proof whitespace.
    let (status, _, body) = send(
        &app,
        Method::POST,
        "/v1/host-requests",
        &[],
        Some(json!({ "proof": create_proof(&host, "env-skew", "theo@example.com", false) })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let cancel_id = body.unwrap()["requestId"].as_str().unwrap().to_owned();
    let padded_cancel = format!(
        "  {}\n",
        action_proof(&host, "env-skew", &cancel_id, "cancel")
    );
    let (status, _, body) = send(
        &app,
        Method::POST,
        &format!("/v1/host-requests/{cancel_id}/cancel"),
        &[],
        Some(json!({ "proof": padded_cancel })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.unwrap()["status"], "cancelled");
}

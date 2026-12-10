//! Host enrollment requests: a machine without an account token asks to join an account,
//! and a signed-in device approves or rejects it for that exact host key.
use super::{
    links::LinkError,
    timestamp,
    tokens::{field, segment, verified_at, ClerkPrincipal, CHALLENGE},
    RelayService,
};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use jsonwebtoken::DecodingKey;
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};

const CLERK_USER_ID_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_');
use rand::RngCore;
use rusqlite::{params, OptionalExtension, Row, TransactionBehavior};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

pub(crate) const HOST_REQUEST_TYP: &str = "t3-env-host-request+jwt";
pub(crate) const LINK_PROOF_TYP: &str = "t3-env-link+jwt";
pub(crate) const REQUEST_LIFETIME_DAYS: i64 = 7;
pub(crate) const RETENTION_AFTER_EXPIRY_DAYS: i64 = 7;
pub(crate) const MAX_PENDING_PER_ADDRESS: i64 = 10;
pub(crate) const HOST_PROOF_MAX_AGE_SECONDS: i64 = 5 * 60;
pub(crate) const HOST_PROOF_CLOCK_TOLERANCE_SECONDS: i64 = 60;
pub(crate) const HOST_REQUEST_CREATE_RATE_LIMIT: usize = 20;
pub(crate) const HOST_REQUEST_CREATE_RATE_PERIOD_SECONDS: i64 = 60;
const HOST_REQUEST_CREATE_RATE_MAX_BUCKETS: usize = 4_096;
const HOST_REQUEST_CREATE_RATE_SWEEP_INTERVAL_SECONDS: i64 = 60;

#[derive(Debug)]
pub(crate) enum HostRequestError {
    Invalid(&'static str),
    NotFound,
    Conflict(String),
    RateLimited { retry_after_seconds: Option<u64> },
    Persistence,
    DirectoryUnavailable,
    Internal,
    Link(LinkError),
}

impl From<rusqlite::Error> for HostRequestError {
    fn from(_: rusqlite::Error) -> Self {
        Self::Persistence
    }
}

#[derive(Default)]
struct RateLimiterState {
    buckets: HashMap<[u8; 32], VecDeque<i64>>,
    last_sweep: i64,
}

/// Bounded sliding-window per-IP rate limiter for public host request creation.
#[derive(Default)]
pub(crate) struct CreateRateLimiter {
    state: Mutex<RateLimiterState>,
}

impl CreateRateLimiter {
    pub(crate) fn allow(&self, key: &str, now_secs: i64) -> bool {
        self.allow_with_cap(key, now_secs, HOST_REQUEST_CREATE_RATE_MAX_BUCKETS)
    }

    fn allow_with_cap(&self, raw_key: &str, now_secs: i64, max_buckets: usize) -> bool {
        let normalized = raw_key.trim();
        let effective = if normalized.is_empty() {
            "unknown"
        } else {
            normalized
        };
        let key_hash: [u8; 32] = Sha256::digest(effective.as_bytes()).into();
        let cutoff = now_secs.saturating_sub(HOST_REQUEST_CREATE_RATE_PERIOD_SECONDS);

        let mut state = self.state.lock().unwrap();
        if now_secs.saturating_sub(state.last_sweep)
            >= HOST_REQUEST_CREATE_RATE_SWEEP_INTERVAL_SECONDS
            || state.buckets.len() >= max_buckets
        {
            state.buckets.retain(|_, entries| {
                while entries.front().is_some_and(|&ts| ts <= cutoff) {
                    entries.pop_front();
                }
                !entries.is_empty()
            });
            state.last_sweep = now_secs;
        }

        if let Some(entries) = state.buckets.get_mut(&key_hash) {
            while entries.front().is_some_and(|&ts| ts <= cutoff) {
                entries.pop_front();
            }
            if entries.len() >= HOST_REQUEST_CREATE_RATE_LIMIT {
                return false;
            }
            entries.push_back(now_secs);
            return true;
        }

        if state.buckets.len() >= max_buckets {
            return false;
        }
        let mut entries = VecDeque::with_capacity(4);
        entries.push_back(now_secs);
        state.buckets.insert(key_hash, entries);
        true
    }
}

#[derive(Clone, Debug)]
struct HostRequestRow {
    request_id: String,
    environment_id: String,
    environment_public_key: String,
    host_key_thumbprint: String,
    address_digest: String,
    managed_tunnels_enabled: bool,
    reported_json: Value,
    observed_json: Option<Value>,
    status: String,
    approver_user_id: Option<String>,
    created_at: String,
    last_seen_at: String,
    expires_at: String,
    decided_at: Option<String>,
}

impl HostRequestRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        let reported_raw: String = row.get(6)?;
        let observed_raw: Option<String> = row.get(7)?;
        Ok(Self {
            request_id: row.get(0)?,
            environment_id: row.get(1)?,
            environment_public_key: row.get(2)?,
            host_key_thumbprint: row.get(3)?,
            address_digest: row.get(4)?,
            managed_tunnels_enabled: row.get::<_, i64>(5)? != 0,
            reported_json: serde_json::from_str(&reported_raw)
                .unwrap_or_else(|_| json!({"hostName":"","platform":"","arch":"","version":""})),
            observed_json: observed_raw.and_then(|raw| serde_json::from_str(&raw).ok()),
            status: row.get(8)?,
            approver_user_id: row.get(9)?,
            created_at: row.get(10)?,
            last_seen_at: row.get(11)?,
            expires_at: row.get(12)?,
            decided_at: row.get(13)?,
        })
    }

    fn effective_status(&self, now: &str) -> String {
        let active = self.status == "pending" || self.status == "approved";
        if active && self.expires_at.as_str() <= now {
            "expired".to_owned()
        } else {
            self.status.clone()
        }
    }

    fn to_client_record(&self, now: &str) -> Value {
        json!({
            "requestId": self.request_id,
            "status": self.effective_status(now),
            "environmentId": self.environment_id,
            "environmentPublicKey": self.environment_public_key,
            "hostKeyThumbprint": self.host_key_thumbprint,
            "managedTunnelsEnabled": self.managed_tunnels_enabled,
            "reported": self.reported_json,
            "observed": self.observed_json,
            "createdAt": self.created_at,
            "lastSeenAt": self.last_seen_at,
            "expiresAt": self.expires_at,
            "decidedAt": self.decided_at,
        })
    }

    fn to_host_view(&self, now: &str, challenge: Option<String>) -> Value {
        json!({
            "requestId": self.request_id,
            "status": self.effective_status(now),
            "expiresAt": self.expires_at,
            "challenge": challenge,
        })
    }
}

const SELECT_COLUMNS: &str = "request_id,environment_id,environment_public_key,host_key_thumbprint,address_digest,managed_tunnels_enabled,reported_json,observed_json,status,approver_user_id,created_at,last_seen_at,expires_at,decided_at";

/// base64url SHA-256 of the key's SPKI DER bytes. `None` when the PEM does not decode.
pub(crate) fn host_key_thumbprint(public_key_pem: &str) -> Option<String> {
    let normalized = public_key_pem
        .replace("\\n", "\n")
        .replace("-----BEGIN PUBLIC KEY-----", "")
        .replace("-----END PUBLIC KEY-----", "");
    let body: String = normalized.chars().filter(|c| !c.is_whitespace()).collect();
    if body.is_empty() {
        return None;
    }
    let der = STANDARD.decode(&body).ok()?;
    Some(URL_SAFE_NO_PAD.encode(Sha256::digest(&der)))
}

/// Normalized recipient email digest; neither the relay nor host disk records store plaintext emails.
pub(crate) fn host_request_address_digest(address: &str) -> String {
    let normalized = format!(
        "t3-host-request-address-v1:{}",
        address.trim().to_lowercase()
    );
    URL_SAFE_NO_PAD.encode(Sha256::digest(normalized.as_bytes()))
}

pub(crate) fn is_valid_host_request_id(raw: &str) -> bool {
    let id = raw.trim();
    let Some(suffix) = id.strip_prefix("hr_") else {
        return false;
    };
    (16..=64).contains(&suffix.len())
        && suffix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn is_valid_address(address: &str) -> bool {
    let Some((local, domain)) = address.split_once('@') else {
        return false;
    };
    if local.is_empty()
        || domain.is_empty()
        || domain.contains('@')
        || address.chars().any(char::is_whitespace)
    {
        return false;
    }
    let Some((host, tld)) = domain.rsplit_once('.') else {
        return false;
    };
    !host.is_empty() && !tld.is_empty()
}

fn short_text<'a>(value: &'a Value, key: &str, max_utf16: usize) -> Option<&'a str> {
    let s = value.get(key)?.as_str()?.trim();
    if s.is_empty() || s.encode_utf16().count() > max_utf16 {
        return None;
    }
    Some(s)
}

fn validate_reported(value: &Value) -> Option<Value> {
    let reported = value.get("reported")?;
    if !reported.is_object() {
        return None;
    }
    let host_name = short_text(reported, "hostName", 128)?;
    let platform = short_text(reported, "platform", 32)?;
    let arch = short_text(reported, "arch", 32)?;
    let version = short_text(reported, "version", 64)?;
    Some(json!({
        "hostName": host_name,
        "platform": platform,
        "arch": arch,
        "version": version,
    }))
}

fn validate_create_payload_shape(claims: &Value) -> Option<(String, String, String, bool, Value)> {
    field(claims, "iss")?;
    field(claims, "aud")?;
    field(claims, "sub")?;
    field(claims, "jti")?;
    claims.get("iat")?.as_i64()?;
    claims.get("exp")?.as_i64()?;
    if claims.get("action").and_then(Value::as_str) != Some("create") {
        return None;
    }
    let environment_id = field(claims, "environmentId")?.trim().to_owned();
    let environment_public_key = field(claims, "environmentPublicKey")?.trim().to_owned();
    let address = short_text(claims, "address", 320)?.to_owned();
    let managed_tunnels_enabled = claims.get("managedTunnelsEnabled")?.as_bool()?;
    let reported = validate_reported(claims)?;
    Some((
        environment_id,
        environment_public_key,
        address,
        managed_tunnels_enabled,
        reported,
    ))
}

fn validate_action_payload_shape(claims: &Value) -> Option<(String, String)> {
    field(claims, "iss")?;
    field(claims, "aud")?;
    field(claims, "sub")?;
    field(claims, "jti")?;
    claims.get("iat")?.as_i64()?;
    claims.get("exp")?.as_i64()?;
    field(claims, "environmentId")?;
    field(claims, "environmentPublicKey")?;
    let action = claims.get("action")?.as_str()?;
    if !matches!(action, "poll" | "cancel") {
        return None;
    }
    let request_id = field(claims, "requestId")?.trim();
    if !is_valid_host_request_id(request_id) {
        return None;
    }
    Some((action.to_owned(), request_id.to_owned()))
}

fn validate_link_proof_payload(claims: &Value) -> Option<(String, String, String)> {
    field(claims, "iss")?;
    field(claims, "aud")?;
    field(claims, "sub")?;
    field(claims, "jti")?;
    claims.get("iat")?.as_i64()?;
    claims.get("exp")?.as_i64()?;
    let challenge = field(claims, "challenge")?.trim().to_owned();
    let environment_id = field(claims, "environmentId")?.trim().to_owned();
    let environment_public_key = field(claims, "environmentPublicKey")?.trim().to_owned();

    let descriptor = claims.get("descriptor")?;
    field(descriptor, "environmentId")?;
    field(descriptor, "label")?;
    field(descriptor, "serverVersion")?;
    if !descriptor.get("capabilities").is_some_and(Value::is_object) {
        return None;
    }
    let platform = descriptor.get("platform")?;
    if !matches!(
        platform.get("os").and_then(Value::as_str),
        Some("darwin" | "linux" | "windows" | "unknown")
    ) || !matches!(
        platform.get("arch").and_then(Value::as_str),
        Some("arm64" | "x64" | "other")
    ) {
        return None;
    }

    let endpoint = claims.get("endpoint")?;
    field(endpoint, "httpBaseUrl")?;
    field(endpoint, "wsBaseUrl")?;
    if !matches!(
        endpoint.get("providerKind").and_then(Value::as_str),
        Some("manual" | "cloudflare_tunnel" | "t3_relay")
    ) {
        return None;
    }

    let origin = claims.get("origin")?;
    field(origin, "localHttpHost")?;
    let port = origin.get("localHttpPort")?.as_u64()?;
    if !(1..=65535).contains(&port) {
        return None;
    }

    let scopes = claims.get("scopes")?.as_array()?;
    if !scopes.iter().all(|s| {
        matches!(
            s.as_str(),
            Some("agent_activity_notifications" | "managed_tunnels")
        )
    }) {
        return None;
    }

    Some((environment_id, environment_public_key, challenge))
}

fn generate_request_id() -> String {
    let mut bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut bytes);
    format!("hr_{}", URL_SAFE_NO_PAD.encode(bytes))
}

impl RelayService {
    pub(crate) fn allow_host_request_create(&self, client_ip: &str) -> bool {
        self.host_request_rate_limiter
            .allow(client_ip, OffsetDateTime::now_utc().unix_timestamp())
    }

    pub(crate) async fn verified_address_digests(
        &self,
        principal: &ClerkPrincipal,
    ) -> Result<Vec<String>, HostRequestError> {
        let Some(secret_key) = self.clerk_secret_key.as_deref() else {
            return Ok(principal
                .verified_emails
                .iter()
                .map(|email| host_request_address_digest(email))
                .collect());
        };
        let encoded_user_id = utf8_percent_encode(&principal.user_id, CLERK_USER_ID_SEGMENT);
        let url = format!("{}/v1/users/{encoded_user_id}", self.clerk_api_url);
        let response = self
            .http
            .get(&url)
            .bearer_auth(secret_key)
            .send()
            .await
            .map_err(|_| HostRequestError::DirectoryUnavailable)?;
        if !response.status().is_success() {
            return Err(HostRequestError::DirectoryUnavailable);
        }
        let body: Value = response
            .json()
            .await
            .map_err(|_| HostRequestError::DirectoryUnavailable)?;
        let addresses = body
            .get("email_addresses")
            .and_then(Value::as_array)
            .ok_or(HostRequestError::DirectoryUnavailable)?;
        let mut digests = Vec::new();
        for entry in addresses {
            let verified = entry
                .get("verification")
                .and_then(|v| v.get("status"))
                .and_then(Value::as_str)
                == Some("verified");
            if !verified {
                continue;
            }
            if let Some(email) = entry
                .get("email_address")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let digest = host_request_address_digest(email);
                if !digests.contains(&digest) {
                    digests.push(digest);
                }
            }
        }
        Ok(digests)
    }

    fn verify_host_proof<T, F>(
        &self,
        token: &str,
        public_key: &str,
        environment_id: &str,
        now_secs: i64,
        validate_payload: F,
    ) -> Result<T, HostRequestError>
    where
        F: FnOnce(&Value) -> Option<T>,
    {
        let invalid = || HostRequestError::Invalid("invalid_proof");
        let thumbprint = host_key_thumbprint(public_key).ok_or_else(invalid)?;
        let normalized_key = public_key.replace("\\n", "\n");
        let key =
            DecodingKey::from_ed_pem(normalized_key.trim().as_bytes()).map_err(|_| invalid())?;
        let claims = verified_at(
            token,
            &key,
            HOST_REQUEST_TYP,
            &format!("t3-env:{environment_id}"),
            &self.issuer,
            Some(HOST_PROOF_MAX_AGE_SECONDS),
            HOST_PROOF_CLOCK_TOLERANCE_SECONDS,
            now_secs,
        )
        .ok_or_else(invalid)?;
        if field(&claims, "sub").map(str::trim) != Some(environment_id)
            || field(&claims, "environmentId").map(str::trim) != Some(environment_id)
        {
            return Err(invalid());
        }
        // Validate the endpoint-specific payload schema before consuming `jti`, so a
        // schema-invalid or misrouted proof never burns its replay nonce.
        let validated = validate_payload(&claims).ok_or_else(invalid)?;
        let iat = claims["iat"].as_i64().ok_or_else(invalid)?;
        let exp = claims["exp"].as_i64().ok_or_else(invalid)?;
        let jti = field(&claims, "jti").ok_or_else(invalid)?.trim();
        let replay_expires = exp
            .min(iat.saturating_add(HOST_PROOF_MAX_AGE_SECONDS))
            .saturating_add(HOST_PROOF_CLOCK_TOLERANCE_SECONDS)
            .saturating_add(1);
        let consumed = self.consume_at(
            &format!("host-request:{thumbprint}"),
            jti,
            replay_expires,
            now_secs,
        )?;
        if !consumed {
            return Err(invalid());
        }
        Ok(validated)
    }

    fn get_host_request(&self, request_id: &str) -> rusqlite::Result<Option<HostRequestRow>> {
        let db = self.db.lock().unwrap();
        db.query_row(
            &format!("SELECT {SELECT_COLUMNS} FROM host_request WHERE request_id=?1"),
            [request_id],
            HostRequestRow::from_row,
        )
        .optional()
    }

    fn host_request_conflict(
        &self,
        request_id: &str,
        now: &str,
    ) -> Result<HostRequestError, HostRequestError> {
        let Some(current) = self.get_host_request(request_id)? else {
            return Ok(HostRequestError::NotFound);
        };
        Ok(HostRequestError::Conflict(current.effective_status(now)))
    }

    fn authorize_host_action(
        &self,
        request_id: &str,
        proof: &str,
        action: &str,
        now_secs: i64,
    ) -> Result<HostRequestRow, HostRequestError> {
        let row = self
            .get_host_request(request_id)?
            .ok_or(HostRequestError::NotFound)?;
        self.verify_host_proof(
            proof,
            &row.environment_public_key,
            &row.environment_id,
            now_secs,
            |claims| {
                let (claimed_action, claimed_request_id) = validate_action_payload_shape(claims)?;
                (claimed_action == action && claimed_request_id == request_id).then_some(())
            },
        )?;
        Ok(row)
    }

    fn issue_host_request_challenge(
        &self,
        row: &HostRequestRow,
        approver_user_id: &str,
        now: OffsetDateTime,
    ) -> Result<String, HostRequestError> {
        let iat = now.unix_timestamp();
        let exp = iat + 5 * 60;
        let payload = json!({
            "kind": "environment_link_challenge",
            "iss": self.issuer,
            "aud": self.issuer,
            "sub": approver_user_id,
            "jti": Uuid::new_v4(),
            "iat": iat,
            "exp": exp,
            "notificationsEnabled": true,
            "liveActivitiesEnabled": true,
            "managedTunnelsEnabled": row.managed_tunnels_enabled,
        });
        self.keys
            .mint(CHALLENGE, &payload)
            .ok_or(HostRequestError::Internal)
    }

    pub(crate) fn create_host_request(
        &self,
        proof: &str,
        observed: Option<&Value>,
    ) -> Result<Value, HostRequestError> {
        self.create_host_request_at(proof, observed, OffsetDateTime::now_utc())
    }

    pub(crate) fn create_host_request_at(
        &self,
        proof: &str,
        observed: Option<&Value>,
        now: OffsetDateTime,
    ) -> Result<Value, HostRequestError> {
        let invalid = || HostRequestError::Invalid("invalid_proof");
        let unverified = segment(proof, 1).ok_or_else(invalid)?;
        let (unverified_env_id, unverified_pub_key, _, _, _) =
            validate_create_payload_shape(&unverified).ok_or_else(invalid)?;
        let (environment_id, environment_public_key, address, managed_tunnels_enabled, reported) =
            self.verify_host_proof(
                proof,
                &unverified_pub_key,
                &unverified_env_id,
                now.unix_timestamp(),
                validate_create_payload_shape,
            )?;
        if !is_valid_address(&address) {
            return Err(HostRequestError::Invalid("invalid_address"));
        }
        let thumbprint = host_key_thumbprint(&environment_public_key).ok_or_else(invalid)?;
        let address_digest = host_request_address_digest(&address);
        let now_str = timestamp(now);
        let expires_str = timestamp(now + Duration::days(REQUEST_LIFETIME_DAYS));
        let observed_str = observed.map(Value::to_string);

        let mut db = self.db.lock().unwrap();
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Free the active-key unique index from rows that expired before pruning ran.
        tx.execute(
            "UPDATE host_request SET status='expired'
             WHERE environment_id=?1 AND host_key_thumbprint=?2
               AND status IN ('pending','approved') AND expires_at<=?3",
            params![environment_id, thumbprint, now_str],
        )?;
        let current = tx
            .query_row(
                &format!(
                    "SELECT {SELECT_COLUMNS} FROM host_request
                     WHERE environment_id=?1 AND host_key_thumbprint=?2
                       AND status IN ('pending','approved') LIMIT 1"
                ),
                params![environment_id, thumbprint],
                HostRequestRow::from_row,
            )
            .optional()?;
        if let Some(mut existing) = current {
            if existing.address_digest == address_digest
                && existing.managed_tunnels_enabled == managed_tunnels_enabled
            {
                if let Some(ref obs) = observed_str {
                    tx.execute(
                        "UPDATE host_request SET last_seen_at=?1, observed_json=?2 WHERE request_id=?3",
                        params![now_str, obs, existing.request_id],
                    )?;
                    existing.observed_json = observed.cloned();
                } else {
                    tx.execute(
                        "UPDATE host_request SET last_seen_at=?1 WHERE request_id=?2",
                        params![now_str, existing.request_id],
                    )?;
                }
                existing.last_seen_at = now_str.clone();
                tx.commit()?;
                return Ok(existing.to_host_view(&now_str, None));
            }
        }
        let pending_count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM host_request
             WHERE address_digest=?1 AND status='pending' AND expires_at>?2
               AND (environment_id!=?3 OR host_key_thumbprint!=?4)",
            params![address_digest, now_str, environment_id, thumbprint],
            |r| r.get(0),
        )?;
        if pending_count >= MAX_PENDING_PER_ADDRESS {
            return Err(HostRequestError::RateLimited {
                retry_after_seconds: None,
            });
        }
        tx.execute(
            "UPDATE host_request SET status='cancelled', decided_at=?1
             WHERE environment_id=?2 AND host_key_thumbprint=?3
               AND status IN ('pending','approved')",
            params![now_str, environment_id, thumbprint],
        )?;
        let request_id = generate_request_id();
        tx.execute(
            "INSERT INTO host_request(
                request_id,environment_id,environment_public_key,host_key_thumbprint,
                address_digest,managed_tunnels_enabled,reported_json,observed_json,
                status,approver_user_id,created_at,last_seen_at,expires_at,decided_at
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'pending',NULL,?9,?9,?10,NULL)",
            params![
                request_id,
                environment_id,
                environment_public_key,
                thumbprint,
                address_digest,
                managed_tunnels_enabled,
                reported.to_string(),
                observed_str,
                now_str,
                expires_str,
            ],
        )?;
        tx.commit()?;
        Ok(json!({
            "requestId": request_id,
            "status": "pending",
            "expiresAt": expires_str,
            "challenge": null,
        }))
    }

    pub(crate) fn poll_host_request(
        &self,
        request_id: &str,
        proof: &str,
        observed: Option<&Value>,
    ) -> Result<Value, HostRequestError> {
        self.poll_host_request_at(request_id, proof, observed, OffsetDateTime::now_utc())
    }

    pub(crate) fn poll_host_request_at(
        &self,
        request_id: &str,
        proof: &str,
        observed: Option<&Value>,
        now: OffsetDateTime,
    ) -> Result<Value, HostRequestError> {
        let row = self.authorize_host_action(request_id, proof, "poll", now.unix_timestamp())?;
        let now_str = timestamp(now);
        {
            let db = self.db.lock().unwrap();
            if let Some(obs) = observed {
                db.execute(
                    "UPDATE host_request SET last_seen_at=?1, observed_json=?2 WHERE request_id=?3",
                    params![now_str, obs.to_string(), row.request_id],
                )?;
            } else {
                db.execute(
                    "UPDATE host_request SET last_seen_at=?1 WHERE request_id=?2",
                    params![now_str, row.request_id],
                )?;
            }
        }
        let challenge = if row.effective_status(&now_str) == "approved" {
            match row.approver_user_id.as_deref() {
                Some(approver) => Some(self.issue_host_request_challenge(&row, approver, now)?),
                None => None,
            }
        } else {
            None
        };
        Ok(row.to_host_view(&now_str, challenge))
    }

    pub(crate) fn cancel_host_request(
        &self,
        request_id: &str,
        proof: &str,
    ) -> Result<Value, HostRequestError> {
        self.cancel_host_request_at(request_id, proof, OffsetDateTime::now_utc())
    }

    pub(crate) fn cancel_host_request_at(
        &self,
        request_id: &str,
        proof: &str,
        now: OffsetDateTime,
    ) -> Result<Value, HostRequestError> {
        let found =
            self.authorize_host_action(request_id, proof, "cancel", now.unix_timestamp())?;
        let now_str = timestamp(now);
        let updated = {
            let mut db = self.db.lock().unwrap();
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let changed = tx.execute(
                "UPDATE host_request SET status='cancelled', decided_at=?1
                 WHERE request_id=?2 AND status IN ('pending','approved') AND expires_at>?1",
                params![now_str, found.request_id],
            )?;
            let row = if changed > 0 {
                tx.query_row(
                    &format!("SELECT {SELECT_COLUMNS} FROM host_request WHERE request_id=?1"),
                    [&found.request_id],
                    HostRequestRow::from_row,
                )
                .optional()?
            } else {
                None
            };
            tx.commit()?;
            row
        };
        let row = match updated {
            Some(row) => row,
            None => self.get_host_request(&found.request_id)?.unwrap_or(found),
        };
        Ok(row.to_host_view(&now_str, None))
    }

    pub(crate) fn link_host_request(
        &self,
        request_id: &str,
        proof: &str,
    ) -> Result<Value, HostRequestError> {
        self.link_host_request_at(request_id, proof, OffsetDateTime::now_utc())
    }

    pub(crate) fn link_host_request_at(
        &self,
        request_id: &str,
        proof: &str,
        now: OffsetDateTime,
    ) -> Result<Value, HostRequestError> {
        let invalid = || HostRequestError::Invalid("invalid_proof");
        let row = self
            .get_host_request(request_id)?
            .ok_or(HostRequestError::NotFound)?;
        let now_str = timestamp(now);
        let eff_status = row.effective_status(&now_str);
        let Some(approver_user_id) = row.approver_user_id.as_deref() else {
            return Err(HostRequestError::Conflict(eff_status));
        };
        if eff_status != "approved" {
            return Err(HostRequestError::Conflict(eff_status));
        }

        // Validate everything the claim depends on before spending it, so a stranger or
        // stale challenge cannot burn the approval.
        let unverified = segment(proof, 1).ok_or_else(invalid)?;
        let (claimed_env_id, claimed_pub_key, _) =
            validate_link_proof_payload(&unverified).ok_or_else(invalid)?;
        if claimed_env_id != row.environment_id
            || host_key_thumbprint(&claimed_pub_key).as_deref()
                != Some(row.host_key_thumbprint.as_str())
        {
            return Err(HostRequestError::Invalid("key_mismatch"));
        }

        let normalized_host_key = row.environment_public_key.replace("\\n", "\n");
        let host_key = DecodingKey::from_ed_pem(normalized_host_key.trim().as_bytes())
            .map_err(|_| invalid())?;
        let verified_proof = verified_at(
            proof,
            &host_key,
            LINK_PROOF_TYP,
            &format!("t3-env:{}", row.environment_id),
            &self.issuer,
            Some(HOST_PROOF_MAX_AGE_SECONDS),
            HOST_PROOF_CLOCK_TOLERANCE_SECONDS,
            now.unix_timestamp(),
        )
        .ok_or_else(invalid)?;
        let (_, _, challenge_token) =
            validate_link_proof_payload(&verified_proof).ok_or_else(invalid)?;
        if verified_proof["exp"].as_i64().ok_or_else(invalid)? <= now.unix_timestamp() {
            return Err(HostRequestError::Link(LinkError::Expired));
        }
        let verify_key = self.keys.verify.as_ref().ok_or_else(invalid)?;
        let challenge = verified_at(
            &challenge_token,
            verify_key,
            CHALLENGE,
            &self.issuer,
            &self.issuer,
            Some(HOST_PROOF_MAX_AGE_SECONDS),
            HOST_PROOF_CLOCK_TOLERANCE_SECONDS,
            now.unix_timestamp(),
        )
        .ok_or_else(invalid)?;
        if challenge.get("kind").and_then(Value::as_str) != Some("environment_link_challenge")
            || challenge.get("sub").and_then(Value::as_str) != Some(approver_user_id)
            || challenge
                .get("notificationsEnabled")
                .and_then(Value::as_bool)
                != Some(true)
            || challenge
                .get("liveActivitiesEnabled")
                .and_then(Value::as_bool)
                != Some(true)
            || (row.managed_tunnels_enabled
                && challenge
                    .get("managedTunnelsEnabled")
                    .and_then(Value::as_bool)
                    != Some(true))
        {
            return Err(invalid());
        }

        // Spend the approval atomically. A linker failure after this never reopens the request.
        let spent = {
            let mut db = self.db.lock().unwrap();
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let changed = tx.execute(
                "UPDATE host_request SET status='linked'
                 WHERE request_id=?1 AND status='approved' AND expires_at>?2
                   AND approver_user_id=?3 AND environment_id=?4 AND host_key_thumbprint=?5",
                params![
                    row.request_id,
                    now_str,
                    approver_user_id,
                    row.environment_id,
                    row.host_key_thumbprint,
                ],
            )?;
            tx.commit()?;
            changed > 0
        };
        if !spent {
            return Err(self.host_request_conflict(&row.request_id, &now_str)?);
        }

        let link_body = json!({
            "proof": proof,
            "notificationsEnabled": true,
            "liveActivitiesEnabled": true,
            "managedTunnelsEnabled": row.managed_tunnels_enabled,
        });
        self.link_at(approver_user_id, &link_body, now)
            .map_err(HostRequestError::Link)
    }

    pub(crate) fn list_host_requests(&self, digests: &[String]) -> Result<Value, HostRequestError> {
        self.list_host_requests_at(digests, OffsetDateTime::now_utc())
    }

    pub(crate) fn list_host_requests_at(
        &self,
        digests: &[String],
        now: OffsetDateTime,
    ) -> Result<Value, HostRequestError> {
        if digests.is_empty() {
            return Ok(json!({ "requests": [] }));
        }
        let now_str = timestamp(now);
        let placeholders = vec!["?"; digests.len()].join(",");
        let sql = format!(
            "SELECT {SELECT_COLUMNS} FROM host_request
             WHERE address_digest IN ({placeholders})
               AND status IN ('pending','approved')
               AND expires_at>?
             ORDER BY created_at DESC
             LIMIT 100"
        );
        let db = self.db.lock().unwrap();
        let mut stmt = db.prepare(&sql)?;
        let mut args: Vec<&dyn rusqlite::ToSql> = Vec::with_capacity(digests.len() + 1);
        for digest in digests {
            args.push(digest);
        }
        args.push(&now_str);
        let rows = stmt
            .query_map(args.as_slice(), HostRequestRow::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let requests: Vec<Value> = rows
            .into_iter()
            .map(|row| row.to_client_record(&now_str))
            .collect();
        Ok(json!({ "requests": requests }))
    }

    pub(crate) async fn approve_host_request_for_principal(
        &self,
        principal: &ClerkPrincipal,
        request_id: &str,
        thumbprint: &str,
    ) -> Result<Value, HostRequestError> {
        let row = self
            .get_host_request(request_id)?
            .ok_or(HostRequestError::NotFound)?;
        let digests = self.verified_address_digests(principal).await?;
        if !digests.iter().any(|d| d == &row.address_digest) {
            return Err(HostRequestError::NotFound);
        }
        self.approve_host_request_row(
            &principal.user_id,
            &row,
            thumbprint,
            OffsetDateTime::now_utc(),
        )
    }

    #[cfg(test)]
    pub(crate) fn approve_host_request_at(
        &self,
        user_id: &str,
        digests: &[String],
        request_id: &str,
        thumbprint: &str,
        now: OffsetDateTime,
    ) -> Result<Value, HostRequestError> {
        let row = self
            .get_host_request(request_id)?
            .ok_or(HostRequestError::NotFound)?;
        if !digests.iter().any(|d| d == &row.address_digest) {
            return Err(HostRequestError::NotFound);
        }
        self.approve_host_request_row(user_id, &row, thumbprint, now)
    }

    fn approve_host_request_row(
        &self,
        user_id: &str,
        row: &HostRequestRow,
        thumbprint: &str,
        now: OffsetDateTime,
    ) -> Result<Value, HostRequestError> {
        let thumbprint = thumbprint.trim();
        if row.host_key_thumbprint != thumbprint {
            return Err(HostRequestError::Invalid("key_mismatch"));
        }
        let now_str = timestamp(now);
        let expires_str = timestamp(now + Duration::days(REQUEST_LIFETIME_DAYS));
        let approved = {
            let mut db = self.db.lock().unwrap();
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let changed = tx.execute(
                "UPDATE host_request
                 SET status='approved', approver_user_id=?1, decided_at=?2, expires_at=?3
                 WHERE request_id=?4 AND status='pending' AND expires_at>?2 AND host_key_thumbprint=?5",
                params![user_id, now_str, expires_str, row.request_id, thumbprint],
            )?;
            let updated = if changed > 0 {
                tx.query_row(
                    &format!("SELECT {SELECT_COLUMNS} FROM host_request WHERE request_id=?1"),
                    [&row.request_id],
                    HostRequestRow::from_row,
                )
                .optional()?
            } else {
                None
            };
            tx.commit()?;
            updated
        };
        let Some(approved) = approved else {
            return Err(self.host_request_conflict(&row.request_id, &now_str)?);
        };
        Ok(approved.to_client_record(&now_str))
    }

    pub(crate) async fn reject_host_request_for_principal(
        &self,
        principal: &ClerkPrincipal,
        request_id: &str,
    ) -> Result<Value, HostRequestError> {
        let row = self
            .get_host_request(request_id)?
            .ok_or(HostRequestError::NotFound)?;
        let digests = self.verified_address_digests(principal).await?;
        if !digests.iter().any(|d| d == &row.address_digest) {
            return Err(HostRequestError::NotFound);
        }
        self.reject_host_request_row(&row, OffsetDateTime::now_utc())
    }

    #[cfg(test)]
    pub(crate) fn reject_host_request_at(
        &self,
        digests: &[String],
        request_id: &str,
        now: OffsetDateTime,
    ) -> Result<Value, HostRequestError> {
        let row = self
            .get_host_request(request_id)?
            .ok_or(HostRequestError::NotFound)?;
        if !digests.iter().any(|d| d == &row.address_digest) {
            return Err(HostRequestError::NotFound);
        }
        self.reject_host_request_row(&row, now)
    }

    fn reject_host_request_row(
        &self,
        row: &HostRequestRow,
        now: OffsetDateTime,
    ) -> Result<Value, HostRequestError> {
        let now_str = timestamp(now);
        let rejected = {
            let mut db = self.db.lock().unwrap();
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let changed = tx.execute(
                "UPDATE host_request
                 SET status='rejected', decided_at=?1
                 WHERE request_id=?2 AND status IN ('pending','approved') AND expires_at>?1",
                params![now_str, row.request_id],
            )?;
            let updated = if changed > 0 {
                tx.query_row(
                    &format!("SELECT {SELECT_COLUMNS} FROM host_request WHERE request_id=?1"),
                    [&row.request_id],
                    HostRequestRow::from_row,
                )
                .optional()?
            } else {
                None
            };
            tx.commit()?;
            updated
        };
        let Some(rejected) = rejected else {
            return Err(self.host_request_conflict(&row.request_id, &now_str)?);
        };
        Ok(rejected.to_client_record(&now_str))
    }

    pub(crate) fn prune_expired_host_requests(&self) -> rusqlite::Result<usize> {
        self.prune_expired_host_requests_at(OffsetDateTime::now_utc())
    }

    pub(crate) fn prune_expired_host_requests_at(
        &self,
        now: OffsetDateTime,
    ) -> rusqlite::Result<usize> {
        let cutoff = timestamp(now - Duration::days(RETENTION_AFTER_EXPIRY_DAYS));
        self.db
            .lock()
            .unwrap()
            .execute("DELETE FROM host_request WHERE expires_at<?1", [cutoff])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{
        pkcs8::{spki::der::pem::LineEnding, EncodePrivateKey, EncodePublicKey},
        SigningKey,
    };
    use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};

    struct TestKeys {
        private_pem: String,
        public_pem: String,
    }

    fn gen_ed25519() -> TestKeys {
        let mut bytes = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut bytes);
        let signing = SigningKey::from_bytes(&bytes);
        TestKeys {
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

    fn sign_ed(keys: &TestKeys, typ: &str, payload: &Value) -> String {
        let mut h = Header::new(Algorithm::EdDSA);
        h.typ = Some(typ.to_owned());
        encode(
            &h,
            payload,
            &EncodingKey::from_ed_pem(keys.private_pem.as_bytes()).unwrap(),
        )
        .unwrap()
    }

    fn make_service(dir: &std::path::Path, mint: &TestKeys) -> RelayService {
        let mut relay = RelayService::open(dir, "127.0.0.1:0".parse().unwrap()).unwrap();
        relay.issuer = "https://relay.example.test".to_owned();
        relay.keys = std::sync::Arc::new(crate::relay_service::tokens::Keys::for_test(
            &mint.public_pem,
            &mint.private_pem,
        ));
        relay
    }

    fn create_proof(
        keys: &TestKeys,
        env_id: &str,
        address: &str,
        managed: bool,
        now: OffsetDateTime,
    ) -> String {
        let iat = now.unix_timestamp();
        sign_ed(
            keys,
            HOST_REQUEST_TYP,
            &json!({
                "iss": format!("t3-env:{env_id}"),
                "aud": "https://relay.example.test",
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
                    "version": "1.0.0"
                }
            }),
        )
    }

    fn action_proof(
        keys: &TestKeys,
        env_id: &str,
        request_id: &str,
        action: &str,
        now: OffsetDateTime,
    ) -> String {
        let iat = now.unix_timestamp();
        sign_ed(
            keys,
            HOST_REQUEST_TYP,
            &json!({
                "iss": format!("t3-env:{env_id}"),
                "aud": "https://relay.example.test",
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

    fn link_proof(
        keys: &TestKeys,
        env_id: &str,
        challenge: &str,
        managed: bool,
        now: OffsetDateTime,
    ) -> String {
        let iat = now.unix_timestamp();
        let scopes = if managed {
            json!(["agent_activity_notifications", "managed_tunnels"])
        } else {
            json!(["agent_activity_notifications"])
        };
        sign_ed(
            keys,
            LINK_PROOF_TYP,
            &json!({
                "iss": format!("t3-env:{env_id}"),
                "aud": "https://relay.example.test",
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
                    "serverVersion": "1.0.0",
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

    #[test]
    fn thumbprint_and_address_digest_match_reference_vectors() {
        let pem = "-----BEGIN PUBLIC KEY-----\nMCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE=\n-----END PUBLIC KEY-----";
        let thumb = host_key_thumbprint(pem).unwrap();
        assert_eq!(thumb.len(), 43);
        assert_eq!(
            host_key_thumbprint(&pem.replace('\n', "\\n")).as_deref(),
            Some(thumb.as_str())
        );
        assert!(host_key_thumbprint("not a key!").is_none());
        assert_eq!(
            host_request_address_digest("  Theo@Example.com "),
            host_request_address_digest("theo@example.com")
        );
        assert!(is_valid_address("theo@example.com"));
        assert!(!is_valid_address("not-an-email"));
        assert!(!is_valid_address("a@b"));
        assert!(!is_valid_address("a b@example.com"));
    }

    #[test]
    fn delayed_approval_extends_lifetime_links_once_and_prunes() {
        let dir = tempfile::tempdir().unwrap();
        let mint = gen_ed25519();
        let host = gen_ed25519();
        let relay = make_service(dir.path(), &mint);
        let owner_digests = vec![host_request_address_digest("theo@example.com")];
        let thumb = host_key_thumbprint(&host.public_pem).unwrap();
        let start = OffsetDateTime::from_unix_timestamp(1_796_126_400).unwrap();

        let created = relay
            .create_host_request_at(
                &create_proof(&host, "env-1", "Theo@Example.com", false, start),
                None,
                start,
            )
            .unwrap();
        let req_id = created["requestId"].as_str().unwrap().to_owned();
        assert_eq!(created["status"], "pending");
        assert!(created["challenge"].is_null());

        // 6 days later: still live and listed.
        let day6 = start + Duration::days(6);
        let listed = relay.list_host_requests_at(&owner_digests, day6).unwrap();
        assert_eq!(listed["requests"].as_array().unwrap().len(), 1);
        assert_eq!(listed["requests"][0]["hostKeyThumbprint"], thumb);

        let approved = relay
            .approve_host_request_at("user_owner", &owner_digests, &req_id, &thumb, day6)
            .unwrap();
        assert_eq!(approved["status"], "approved");

        // 2 more days later (8 days after creation): still alive because approval got 7 new days.
        let day8 = day6 + Duration::days(2);
        let polled = relay
            .poll_host_request_at(
                &req_id,
                &action_proof(&host, "env-1", &req_id, "poll", day8),
                None,
                day8,
            )
            .unwrap();
        assert_eq!(polled["status"], "approved");
        let challenge = polled["challenge"].as_str().unwrap().to_owned();

        let linked = relay
            .link_host_request_at(
                &req_id,
                &link_proof(&host, "env-1", &challenge, false, day8),
                day8,
            )
            .unwrap();
        assert_eq!(linked["ok"], true);
        assert_eq!(linked["cloudUserId"], "user_owner");
        assert_eq!(linked["environmentId"], "env-1");

        // Post-link poll returns linked with no challenge; relink conflicts; list is empty.
        let after = relay
            .poll_host_request_at(
                &req_id,
                &action_proof(&host, "env-1", &req_id, "poll", day8),
                None,
                day8,
            )
            .unwrap();
        assert_eq!(after["status"], "linked");
        assert!(after["challenge"].is_null());
        assert!(matches!(
            relay.link_host_request_at(
                &req_id,
                &link_proof(&host, "env-1", &challenge, false, day8),
                day8,
            ),
            Err(HostRequestError::Conflict(s)) if s == "linked"
        ));
        assert_eq!(
            relay.list_host_requests_at(&owner_digests, day8).unwrap()["requests"]
                .as_array()
                .unwrap()
                .len(),
            0
        );

        // Prune deletes rows 7 days past expiry.
        assert_eq!(relay.prune_expired_host_requests_at(day8).unwrap(), 0);
        let after_retention = day6 + Duration::days(15);
        assert_eq!(
            relay
                .prune_expired_host_requests_at(after_retention)
                .unwrap(),
            1
        );
    }

    #[test]
    fn failed_link_spends_approval_and_cannot_be_retried() {
        let dir = tempfile::tempdir().unwrap();
        let mint = gen_ed25519();
        let host = gen_ed25519();
        let relay = make_service(dir.path(), &mint);
        let owner_digests = vec![host_request_address_digest("theo@example.com")];
        let thumb = host_key_thumbprint(&host.public_pem).unwrap();
        let now = OffsetDateTime::from_unix_timestamp(1_796_126_400).unwrap();

        // managedTunnelsEnabled=true will fail in standalone linker with NoTunnel (503).
        let created = relay
            .create_host_request_at(
                &create_proof(&host, "env-1", "theo@example.com", true, now),
                None,
                now,
            )
            .unwrap();
        let req_id = created["requestId"].as_str().unwrap().to_owned();
        relay
            .approve_host_request_at("user_owner", &owner_digests, &req_id, &thumb, now)
            .unwrap();
        let polled = relay
            .poll_host_request_at(
                &req_id,
                &action_proof(&host, "env-1", &req_id, "poll", now),
                None,
                now,
            )
            .unwrap();
        let challenge = polled["challenge"].as_str().unwrap().to_owned();

        assert!(matches!(
            relay.link_host_request_at(
                &req_id,
                &link_proof(&host, "env-1", &challenge, true, now),
                now,
            ),
            Err(HostRequestError::Link(LinkError::NoTunnel))
        ));
        // Second attempt conflicts with status="linked".
        assert!(matches!(
            relay.link_host_request_at(
                &req_id,
                &link_proof(&host, "env-1", &challenge, true, now),
                now,
            ),
            Err(HostRequestError::Conflict(s)) if s == "linked"
        ));
        // Host can create a brand new request.
        let again = relay
            .create_host_request_at(
                &create_proof(&host, "env-1", "theo@example.com", true, now),
                None,
                now,
            )
            .unwrap();
        assert_eq!(again["status"], "pending");
        assert_ne!(again["requestId"], req_id);
    }

    #[test]
    fn expires_pending_and_persists_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mint = gen_ed25519();
        let host = gen_ed25519();
        let owner_digests = vec![host_request_address_digest("theo@example.com")];
        let thumb = host_key_thumbprint(&host.public_pem).unwrap();
        let start = OffsetDateTime::from_unix_timestamp(1_796_126_400).unwrap();

        let req_id = {
            let relay = make_service(dir.path(), &mint);
            let created = relay
                .create_host_request_at(
                    &create_proof(&host, "env-1", "theo@example.com", false, start),
                    None,
                    start,
                )
                .unwrap();
            created["requestId"].as_str().unwrap().to_owned()
        };

        // Reopen SQLite database.
        let relay = make_service(dir.path(), &mint);
        let day8 = start + Duration::days(8);
        assert_eq!(
            relay.list_host_requests_at(&owner_digests, day8).unwrap()["requests"]
                .as_array()
                .unwrap()
                .len(),
            0
        );
        assert!(matches!(
            relay.approve_host_request_at("user_owner", &owner_digests, &req_id, &thumb, day8),
            Err(HostRequestError::Conflict(s)) if s == "expired"
        ));
        assert!(matches!(
            relay.reject_host_request_at(&owner_digests, &req_id, day8),
            Err(HostRequestError::Conflict(s)) if s == "expired"
        ));
    }

    #[test]
    fn clerk_user_id_encoding_keeps_underscore_and_hyphen_and_blocks_traversal() {
        assert_eq!(
            utf8_percent_encode("user_2abc-XYZ", CLERK_USER_ID_SEGMENT).to_string(),
            "user_2abc-XYZ"
        );
        assert_eq!(
            utf8_percent_encode("../admin%2f1", CLERK_USER_ID_SEGMENT).to_string(),
            "%2E%2E%2Fadmin%252f1"
        );
    }

    #[test]
    fn challenge_cannot_be_replayed_during_clock_tolerance_window() {
        let dir = tempfile::tempdir().unwrap();
        let mint = gen_ed25519();
        let host = gen_ed25519();
        let relay = make_service(dir.path(), &mint);
        let owner_digests = vec![host_request_address_digest("theo@example.com")];
        let thumb = host_key_thumbprint(&host.public_pem).unwrap();
        let t0 = OffsetDateTime::from_unix_timestamp(1_796_126_400).unwrap();

        let created = relay
            .create_host_request_at(
                &create_proof(&host, "env-replay", "theo@example.com", false, t0),
                None,
                t0,
            )
            .unwrap();
        let req_id = created["requestId"].as_str().unwrap().to_owned();
        relay
            .approve_host_request_at("user_owner", &owner_digests, &req_id, &thumb, t0)
            .unwrap();
        let polled = relay
            .poll_host_request_at(
                &req_id,
                &action_proof(&host, "env-replay", &req_id, "poll", t0),
                None,
                t0,
            )
            .unwrap();
        let challenge = polled["challenge"].as_str().unwrap().to_owned();

        // Claim at t0 (challenge exp = t0 + 300, proof exp = t0 + 300).
        relay
            .link_host_request_at(
                &req_id,
                &link_proof(&host, "env-replay", &challenge, false, t0),
                t0,
            )
            .unwrap();

        // At t0 + 310 (past exp, inside 60s clock-tolerance leeway), replaying the same
        // challenge with a fresh link proof must still be rejected as challenge_invalid.
        let t_leeway = t0 + Duration::seconds(310);
        let fresh_body = json!({
            "proof": link_proof(&host, "env-replay", &challenge, false, t_leeway),
            "notificationsEnabled": true,
            "liveActivitiesEnabled": true,
            "managedTunnelsEnabled": false,
        });
        assert!(matches!(
            relay.link_at("user_owner", &fresh_body, t_leeway),
            Err(LinkError::Invalid("challenge_invalid"))
        ));
    }

    #[test]
    fn create_rate_limiter_bounds_buckets_normalizes_blank_keys_and_reclaims_after_window() {
        let limiter = CreateRateLimiter::default();
        let t0 = 1_796_126_400;

        // Blank/whitespace keys collapse to the same "unknown" bucket.
        for i in 0..HOST_REQUEST_CREATE_RATE_LIMIT {
            let key = if i % 2 == 0 { "" } else { "   \t " };
            assert!(limiter.allow_with_cap(key, t0, 4));
        }
        assert!(!limiter.allow_with_cap("unknown", t0, 4));

        // Distinct active keys fill remaining capacity (cap = 4), including huge headers,
        // and fail closed once at capacity.
        let huge_ip = "203.0.113.1-".repeat(1024);
        assert!(limiter.allow_with_cap(&huge_ip, t0, 4));
        assert!(limiter.allow_with_cap("203.0.113.2", t0, 4));
        assert!(limiter.allow_with_cap("203.0.113.3", t0, 4));
        assert!(!limiter.allow_with_cap("203.0.113.4", t0, 4));

        // After the 60s window expires, sweep reclaims buckets and admits new keys.
        let t_after = t0 + HOST_REQUEST_CREATE_RATE_PERIOD_SECONDS + 1;
        assert!(limiter.allow_with_cap("203.0.113.4", t_after, 4));
    }

    #[test]
    fn invalid_shape_and_misrouted_proofs_do_not_consume_jti() {
        let dir = tempfile::tempdir().unwrap();
        let mint = gen_ed25519();
        let host = gen_ed25519();
        let relay = make_service(dir.path(), &mint);
        let now = OffsetDateTime::from_unix_timestamp(1_796_126_400).unwrap();

        let created = relay
            .create_host_request_at(
                &create_proof(&host, "env-jti", "theo@example.com", false, now),
                None,
                now,
            )
            .unwrap();
        let req_id = created["requestId"].as_str().unwrap().to_owned();

        // A valid `create` proof sent to `/poll` fails action schema validation without burning its JTI.
        let create_jwt = create_proof(&host, "env-jti", "other@example.com", false, now);
        assert!(matches!(
            relay.poll_host_request_at(&req_id, &create_jwt, None, now),
            Err(HostRequestError::Invalid("invalid_proof"))
        ));
        let created2 = relay
            .create_host_request_at(&create_jwt, None, now)
            .unwrap();
        let req_id2 = created2["requestId"].as_str().unwrap().to_owned();

        // A valid `poll` proof misrouted to `/cancel` fails without burning its JTI, so `/poll` still succeeds.
        let poll_jwt = action_proof(&host, "env-jti", &req_id2, "poll", now);
        assert!(matches!(
            relay.cancel_host_request_at(&req_id2, &poll_jwt, now),
            Err(HostRequestError::Invalid("invalid_proof"))
        ));
        let polled = relay
            .poll_host_request_at(&req_id2, &poll_jwt, None, now)
            .unwrap();
        assert_eq!(polled["status"], "pending");
    }
}

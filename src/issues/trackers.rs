use crate::{provider_rpc::Reply, AppState};
use serde_json::{json, Value};
use std::path::Path;
use tokio::{fs, io::AsyncWriteExt};
use uuid::Uuid;

/// Gates Jira Cloud's advertisement in `issueTrackers.list` and the `"fields": {}`
/// property on Linear connection rows in `issueTrackers.list`/`issueTrackers.connect`.
/// Main CI currently runs parity suites pinned to v0.1.13 (`2e830d77`), which assert
/// that `issueTrackers.list` returns only Linear and that Linear connection rows omit
/// `"fields": {}`. The v0.1.15 repin PR flips this constant to `true`.
pub(crate) const ENABLE_JIRA_TRACKER: bool = false;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StoredCredential {
    pub(crate) token: String,
    pub(crate) fields: serde_json::Map<String, Value>,
}

impl StoredCredential {
    pub(crate) fn field(&self, key: &str) -> Option<&str> {
        self.fields.get(key).and_then(Value::as_str)
    }
}

fn known_tracker(tracker: &str) -> bool {
    matches!(tracker, "linear" | "jira")
}

fn error(tracker: &str, reason: &str, detail: &str) -> Value {
    json!({"_tag":"IssueTrackerConnectionError","tracker":tracker,"reason":reason,"detail":detail})
}

fn descriptor(tracker: &str) -> Value {
    match tracker {
        "jira" => super::jira::descriptor(),
        _ => json!({
            "tracker": "linear",
            "displayName": "Linear",
            "host": "linear.app",
            "scopeNoun": "team",
            "credential": {
                "label": "Personal API key",
                "helpUrl": "https://linear.app/settings/account/security",
            },
        }),
    }
}

struct StatusRow<'a> {
    tracker: &'a str,
    connected: bool,
    account: Value,
    detail: Value,
    workspace: Option<&'a str>,
    scopes: Value,
    fields: Option<&'a serde_json::Map<String, Value>>,
    include_empty_fields: bool,
}

fn status(row: StatusRow<'_>) -> Value {
    let mut out = descriptor(row.tracker);
    if let Some(map) = out.as_object_mut() {
        map.insert("connected".into(), json!(row.connected));
        map.insert("account".into(), row.account);
        map.insert("detail".into(), row.detail);
        if let Some(ws) = row.workspace {
            map.insert("workspace".into(), json!(ws));
        }
        map.insert("scopes".into(), row.scopes);
        if row.connected {
            if let Some(f) = row.fields {
                if !f.is_empty() || row.include_empty_fields {
                    map.insert("fields".into(), Value::Object(f.clone()));
                }
            }
        }
    }
    out
}

fn disconnected(tracker: &str) -> Value {
    status(StatusRow {
        tracker,
        connected: false,
        account: Value::Null,
        detail: Value::Null,
        workspace: None,
        scopes: json!([]),
        fields: None,
        include_empty_fields: false,
    })
}

/// A connection row of an added account carries its id (`accountFields`).
fn with_account(row: Value, account_id: Option<&str>) -> Value {
    match account_id {
        None => row,
        Some(id) => {
            // After `credential`, where the reference's row places it.
            let mut out = serde_json::Map::new();
            for (key, value) in row.as_object().cloned().unwrap_or_default() {
                let credential = key == "credential";
                out.insert(key, value);
                if credential {
                    out.insert("accountId".into(), json!(id));
                }
            }
            Value::Object(out)
        }
    }
}

fn parse_credential_entry(entry: &Value) -> Option<StoredCredential> {
    let token = entry["token"].as_str()?.to_owned();
    let fields = entry["fields"].as_object().cloned().unwrap_or_default();
    Some(StoredCredential { token, fields })
}

/// The stored credential of `(tracker, account_id)` (`None`: the tracker's first).
pub(super) fn account_credential(
    record: &Value,
    tracker: &str,
    account_id: Option<&str>,
) -> Option<StoredCredential> {
    match (tracker, account_id) {
        ("linear", None) => record["token"].as_str().map(|t| StoredCredential {
            token: t.to_owned(),
            fields: serde_json::Map::new(),
        }),
        (_, None) => parse_credential_entry(&record["credentials"][tracker]),
        (_, Some(id)) => record["accounts"]
            .as_array()?
            .iter()
            .find(|a| a["tracker"].as_str().unwrap_or("linear") == tracker && a["accountId"] == id)
            .and_then(parse_credential_entry),
    }
}

/// The stored credential of `binding`'s tracker and account.
pub(super) fn binding_credential(record: &Value, binding: &Value) -> Option<StoredCredential> {
    let tracker = binding["tracker"].as_str().unwrap_or("linear");
    account_credential(record, tracker, binding["accountId"].as_str())
}

/// All scopes bound to a project: primary `scope` plus any `additionalScopes`.
pub(super) fn binding_scopes(binding: &Value) -> Vec<&str> {
    let mut scopes = Vec::new();
    if let Some(primary) = binding["scope"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        scopes.push(primary);
    }
    if let Some(extra) = binding["additionalScopes"].as_array() {
        for item in extra {
            if let Some(scope) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                scopes.push(scope);
            }
        }
    }
    scopes
}

/// The stored token of a Linear `account_id` (`None`: Linear's first).
pub(super) fn account_token<'a>(record: &'a Value, account_id: Option<&str>) -> Option<&'a str> {
    match account_id {
        None => record["token"].as_str(),
        Some(id) => record["accounts"].as_array()?.iter().find(|a| {
            a["tracker"].as_str().unwrap_or("linear") == "linear" && a["accountId"] == id
        })?["token"]
            .as_str(),
    }
}

/// The credential a Linear project's binding reads with: its account's, or the first's.
pub(super) fn binding_token<'a>(record: &'a Value, binding: &Value) -> Option<&'a str> {
    account_token(record, binding["accountId"].as_str())
}

/// `IssueTrackerAccountId`: 1-64 of `[a-z0-9-]`, not starting with `-`.
fn valid_account_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id.trim() == id
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !id.starts_with('-')
}

async fn probe_linear(credential: &StoredCredential, include_empty_fields: bool) -> Reply {
    let failed = |detail: &str| error("linear", "failed", detail);
    let data = super::linear::probe(&credential.token).await.map_err(|e| {
        let detail = e["detail"]
            .as_str()
            .unwrap_or("Linear rejected the API key.");
        let mut err = error(
            "linear",
            if e["reason"] == "unauthenticated" {
                "rejected"
            } else {
                "failed"
            },
            detail,
        );
        err["cause"] = e["cause"].clone();
        err
    })?;
    let viewer = &data["viewer"];
    let invalid = || failed("Linear returned an unexpected body.");
    let account = ["displayName", "name", "email", "id"]
        .into_iter()
        .find_map(|k| viewer[k].as_str())
        .ok_or_else(invalid)?;
    // The workspace's URL key, which its issue links name (upstream #38854).
    let workspace = data["organization"]["urlKey"]
        .as_str()
        .map(str::trim)
        .filter(|key| !key.is_empty());
    let scopes = data["teams"]["nodes"]
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .map(|t| {
            Ok(json!({
                "key": t["key"].as_str().ok_or_else(invalid)?,
                "name": t["name"].as_str().ok_or_else(invalid)?,
            }))
        })
        .collect::<Result<Vec<_>, Value>>()?;
    Ok(status(StatusRow {
        tracker: "linear",
        connected: true,
        account: json!(account),
        detail: Value::Null,
        workspace,
        scopes: json!(scopes),
        fields: Some(&credential.fields),
        include_empty_fields,
    }))
}

async fn probe_jira(
    state: &AppState,
    credential: &StoredCredential,
    include_empty_fields: bool,
) -> Reply {
    let data = super::jira::probe(state, credential).await.map_err(|e| {
        let detail = e["detail"]
            .as_str()
            .or_else(|| {
                e["cause"]["message"]
                    .as_str()
                    .and_then(|m| m.split_once(": "))
                    .map(|(_, s)| s)
            })
            .unwrap_or("Jira rejected the email or API token.");
        let mut err = error(
            "jira",
            if e["reason"] == "unauthenticated" {
                "rejected"
            } else {
                "failed"
            },
            detail,
        );
        if !e["cause"].is_null() {
            err["cause"] = e["cause"].clone();
        }
        err
    })?;
    let account = data["account"].clone();
    let workspace = data["workspace"].as_str();
    let scopes = data["scopes"].clone();
    Ok(status(StatusRow {
        tracker: "jira",
        connected: true,
        account,
        detail: Value::Null,
        workspace,
        scopes,
        fields: Some(&credential.fields),
        include_empty_fields,
    }))
}

async fn probe(
    state: &AppState,
    tracker: &str,
    credential: &StoredCredential,
    include_empty_fields: bool,
) -> Reply {
    match tracker {
        "jira" => probe_jira(state, credential, include_empty_fields).await,
        _ => probe_linear(credential, include_empty_fields).await,
    }
}

fn extract_fields(tracker: &str, input: &Value) -> Result<serde_json::Map<String, Value>, Value> {
    let mut fields = serde_json::Map::new();
    if tracker != "jira" {
        return Ok(fields);
    }
    let wanted = [("site", "Site"), ("email", "Account email")];
    let provided = input.get("fields").and_then(Value::as_object);
    for (key, label) in wanted {
        let Some(raw) = provided
            .and_then(|map| map.get(key))
            .filter(|v| !v.is_null())
        else {
            return Err(error(
                tracker,
                "rejected",
                &format!("Jira needs its {} too.", label.to_ascii_lowercase()),
            ));
        };
        let Some(value) = raw
            .as_str()
            .map(str::trim)
            .filter(|v| !v.is_empty() && v.len() <= 512)
        else {
            return Err(error(
                tracker,
                "rejected",
                &format!("Jira needs its {} too.", label.to_ascii_lowercase()),
            ));
        };
        fields.insert(key.to_owned(), json!(value));
    }
    Ok(fields)
}

pub(super) async fn read(path: &Path) -> Reply {
    let err = || {
        error(
            "linear",
            "failed",
            "The stored credential could not be read.",
        )
    };
    match fs::read(path).await {
        Ok(bytes) => {
            let v = serde_json::from_slice::<Value>(&bytes).map_err(|_| err())?;
            if !v.is_object() || !v["bindings"].is_object() {
                return Err(err());
            }
            Ok(v)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Ok(json!({"token":null,"bindings":{},"accounts":[]}))
        }
        _ => Err(err()),
    }
}

async fn write(path: &Path, tracker: &str, v: &Value, detail: &str) -> Result<(), Value> {
    let temp = path.with_extension(format!("{}.tmp", Uuid::new_v4()));
    let mut opts = fs::OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let mut f = opts
        .open(&temp)
        .await
        .map_err(|_| error(tracker, "failed", detail))?;
    let result = async {
        f.write_all(v.to_string().as_bytes()).await?;
        f.sync_all().await?;
        drop(f);
        fs::rename(&temp, path).await
    }
    .await;
    if result.is_err() {
        let _ = fs::remove_file(temp).await;
        return Err(error(tracker, "failed", detail));
    }
    Ok(())
}

pub(crate) async fn dispatch(state: &AppState, method: &str, input: &Value) -> Option<Reply> {
    match method {
        "issueTrackers.list" | "issueTrackers.bindProject" | "issueTrackers.connect" => {
            Some(run_with_flag(state, method, input, ENABLE_JIRA_TRACKER).await)
        }
        _ => None,
    }
}

async fn run_with_flag(state: &AppState, method: &str, input: &Value, enable_jira: bool) -> Reply {
    let tracker_opt = if method == "issueTrackers.connect" {
        input["tracker"].as_str()
    } else if method == "issueTrackers.bindProject" && !input["binding"].is_null() {
        input["binding"]["tracker"].as_str()
    } else {
        None
    };
    if let Some(t) = tracker_opt.filter(|t| !known_tracker(t)) {
        return Err(error(
            t,
            "unknown-tracker",
            "This server has no such issue tracker.",
        ));
    }
    if method == "issueTrackers.connect" && tracker_opt.is_none() {
        return Err(error(
            "",
            "unknown-tracker",
            "This server has no such issue tracker.",
        ));
    }
    let tracker = tracker_opt.unwrap_or("linear");
    let failed = |detail: &str| error(tracker, "failed", detail);
    let account_input = |key: &Value| -> Result<Option<String>, Value> {
        match key {
            Value::Null => Ok(None),
            Value::String(id) if valid_account_id(id) => Ok(Some(id.clone())),
            _ => Err(failed("This account is not saved on the server.")),
        }
    };
    let add_account = method == "issueTrackers.connect" && input["addAccount"] == true;
    // The tracker is asked before the lock, so a slow probe never holds up other settings.
    let connected = if method == "issueTrackers.connect" && !input["token"].is_null() {
        let token = input["token"]
            .as_str()
            .map(str::trim)
            .filter(|t| !t.is_empty() && t.len() <= 4096)
            .ok_or_else(|| {
                if tracker == "jira" {
                    error("jira", "rejected", "Jira rejected the email or API token.")
                } else {
                    failed("Linear rejected the API key.")
                }
            })?;
        let fields = extract_fields(tracker, input)?;
        let credential = StoredCredential {
            token: token.to_owned(),
            fields,
        };
        let row = probe(state, tracker, &credential, enable_jira).await?;
        Some((credential, row))
    } else {
        if add_account {
            return Err(failed("A new account needs a credential."));
        }
        None
    };
    let guard = state.issues.lock().await;
    let path = &guard.tracker_file;
    let mut record = read(path).await?;
    if !record["accounts"].is_array() {
        record["accounts"] = json!([]);
    }
    // `requireAccount`: a named account must be one this server saved for this tracker.
    let saved = |record: &Value, kind: &str, id: &Option<String>| match id {
        None => true,
        Some(id) => record["accounts"].as_array().is_some_and(|all| {
            all.iter().any(|a| {
                a["tracker"].as_str().unwrap_or("linear") == kind && a["accountId"] == id.as_str()
            })
        }),
    };
    match method {
        "issueTrackers.list" => {
            drop(guard);
            let current = |kind: &'static str,
                           cred: Option<StoredCredential>,
                           id: Option<String>| async move {
                let row = match cred {
                    Some(cred) => {
                        probe(state, kind, &cred, enable_jira)
                            .await
                            .unwrap_or_else(|e| {
                                status(StatusRow {
                                    tracker: kind,
                                    connected: true,
                                    account: Value::Null,
                                    detail: e["detail"].clone(),
                                    workspace: None,
                                    scopes: json!([]),
                                    fields: Some(&cred.fields),
                                    include_empty_fields: enable_jira,
                                })
                            })
                    }
                    None => disconnected(kind),
                };
                with_account(row, id.as_deref())
            };
            let kinds: &[&'static str] = if enable_jira {
                &["linear", "jira"]
            } else {
                &["linear"]
            };
            let trackers = futures_util::future::join_all(kinds.iter().map(|&kind| {
                let cred = account_credential(&record, kind, None);
                current(kind, cred, None)
            }))
            .await;
            let added = record["accounts"].as_array().cloned().unwrap_or_default();
            let accounts = futures_util::future::join_all(added.iter().filter_map(|a| {
                let kind_str = a["tracker"].as_str().unwrap_or("linear");
                let kind: &'static str = match kind_str {
                    "linear" => "linear",
                    "jira" if enable_jira => "jira",
                    _ => return None,
                };
                let id = a["accountId"].as_str().map(str::to_owned);
                let cred = parse_credential_entry(a);
                Some(current(kind, cred, id))
            }))
            .await;
            // A project bound with an added account is listed apart, so older
            // clients never read another account's team as the first's.
            let mut bindings = serde_json::Map::new();
            let mut account_bindings = serde_json::Map::new();
            for (project, binding) in record["bindings"].as_object().cloned().unwrap_or_default() {
                if binding.get("accountId").is_some() {
                    account_bindings.insert(project, binding);
                } else {
                    bindings.insert(project, binding);
                }
            }
            Ok(json!({
                "trackers": trackers,
                "accounts": accounts,
                "bindings": bindings,
                "accountBindings": account_bindings,
            }))
        }
        "issueTrackers.connect" => {
            let named = account_input(&input["accountId"])?;
            let Some((credential, connection)) = connected else {
                // Disconnect: forget the credential, and unbind its projects.
                if !saved(&record, tracker, &named) {
                    return Err(failed("This account is not saved on the server."));
                }
                match (tracker, &named) {
                    ("linear", None) => record["token"] = Value::Null,
                    (_, None) => {
                        if let Some(creds) = record["credentials"].as_object_mut() {
                            creds.remove(tracker);
                        }
                    }
                    (_, Some(id)) => record["accounts"].as_array_mut().unwrap().retain(|a| {
                        !(a["tracker"].as_str().unwrap_or("linear") == tracker
                            && a["accountId"] == id.as_str())
                    }),
                }
                record["bindings"].as_object_mut().unwrap().retain(|_, b| {
                    !(b["tracker"].as_str() == Some(tracker)
                        && b["accountId"].as_str() == named.as_deref())
                });
                write(
                    path,
                    tracker,
                    &record,
                    "The credential could not be removed.",
                )
                .await?;
                return Ok(with_account(disconnected(tracker), named.as_deref()));
            };
            let account_id = if add_account {
                Some(Uuid::new_v4().to_string())
            } else {
                if !saved(&record, tracker, &named) {
                    return Err(failed("This account is not saved on the server."));
                }
                named
            };
            // `heldElsewhere`: one credential is one account (per tracker).
            let mut held = false;
            if account_id.is_some()
                && account_credential(&record, tracker, None).as_ref() == Some(&credential)
            {
                held = true;
            }
            if !held {
                for a in record["accounts"].as_array().into_iter().flatten() {
                    if a["tracker"].as_str().unwrap_or("linear") != tracker {
                        continue;
                    }
                    let other_id = a["accountId"].as_str();
                    if other_id != account_id.as_deref()
                        && parse_credential_entry(a).as_ref() == Some(&credential)
                    {
                        held = true;
                        break;
                    }
                }
            }
            if held {
                return Err(failed(
                    "This credential is already connected as another account.",
                ));
            }
            match (tracker, &account_id) {
                ("linear", None) => record["token"] = json!(credential.token),
                (_, None) => {
                    if !record["credentials"].is_object() {
                        record["credentials"] = json!({});
                    }
                    record["credentials"][tracker] = json!({
                        "token": credential.token,
                        "fields": credential.fields,
                    });
                }
                (_, Some(id)) if add_account => {
                    let mut entry = json!({
                        "tracker": tracker,
                        "accountId": id,
                        "token": credential.token,
                        "createdAt": crate::auth_service::iso(crate::platform::now_ms()),
                    });
                    if !credential.fields.is_empty() {
                        entry["fields"] = Value::Object(credential.fields.clone());
                    }
                    record["accounts"].as_array_mut().unwrap().push(entry);
                }
                (_, Some(id)) => {
                    for account in record["accounts"].as_array_mut().unwrap() {
                        if account["tracker"].as_str().unwrap_or("linear") == tracker
                            && account["accountId"] == id.as_str()
                        {
                            account["token"] = json!(credential.token);
                            if !credential.fields.is_empty() {
                                account["fields"] = Value::Object(credential.fields.clone());
                            }
                        }
                    }
                }
            }
            write(
                path,
                tracker,
                &record,
                if add_account {
                    "The account could not be saved."
                } else {
                    "The credential could not be stored."
                },
            )
            .await?;
            Ok(with_account(connection, account_id.as_deref()))
        }
        _ => {
            let project = input["projectId"]
                .as_str()
                .ok_or_else(|| failed("The project binding could not be saved."))?;
            if input["binding"].is_null() {
                // An unbind that does not name the binding's account leaves it alone:
                // older clients offer a project bound with an added account as unbound.
                let named = input["accountId"].as_str();
                let current = &record["bindings"][project];
                if !current.is_null() && current["accountId"].as_str() != named {
                    return Ok(Value::Null);
                }
                record["bindings"].as_object_mut().unwrap().remove(project);
            } else {
                let binding_tracker = input["binding"]["tracker"]
                    .as_str()
                    .filter(|t| known_tracker(t))
                    .ok_or_else(|| {
                        error(
                            input["binding"]["tracker"].as_str().unwrap_or(""),
                            "unknown-tracker",
                            "This server has no such issue tracker.",
                        )
                    })?;
                let account_id = account_input(&input["binding"]["accountId"])?;
                if !saved(&record, binding_tracker, &account_id) {
                    return Err(error(
                        binding_tracker,
                        "failed",
                        "This account is not saved on the server.",
                    ));
                }
                // `tracker`, the account, then `scope` (and optional `additionalScopes`).
                const MAX_ISSUE_TRACKER_ADDITIONAL_SCOPES: usize = 250;
                let mut binding = json!({"tracker": binding_tracker});
                if let Some(id) = &account_id {
                    binding["accountId"] = json!(id);
                }
                binding["scope"] = input["binding"]["scope"].clone();
                if let Some(raw_extra) = input["binding"]
                    .get("additionalScopes")
                    .filter(|v| !v.is_null())
                {
                    let Some(items) = raw_extra.as_array() else {
                        return Err(error(
                            binding_tracker,
                            "failed",
                            "The project binding could not be saved.",
                        ));
                    };
                    if items.len() > MAX_ISSUE_TRACKER_ADDITIONAL_SCOPES {
                        return Err(error(
                            binding_tracker,
                            "failed",
                            "The project binding could not be saved.",
                        ));
                    }
                    let mut validated = Vec::with_capacity(items.len());
                    for item in items {
                        let Some(s) = item.as_str().filter(|s| !s.is_empty() && s.trim() == *s)
                        else {
                            return Err(error(
                                binding_tracker,
                                "failed",
                                "The project binding could not be saved.",
                            ));
                        };
                        validated.push(json!(s));
                    }
                    if !validated.is_empty() {
                        binding["additionalScopes"] = Value::Array(validated);
                    }
                }
                record["bindings"][project] = binding;
            }
            write(
                path,
                tracker,
                &record,
                "The project binding could not be saved.",
            )
            .await?;
            Ok(Value::Null)
        }
    }
}

#[cfg(test)]
pub(crate) async fn dispatch_with_jira_enabled(
    state: &AppState,
    method: &str,
    input: &Value,
) -> Option<Reply> {
    match method {
        "issueTrackers.list" | "issueTrackers.bindProject" | "issueTrackers.connect" => {
            Some(run_with_flag(state, method, input, true).await)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_binding_reads_with_its_own_account() {
        let record = json!({
            "token": "first",
            "credentials": {
                "jira": {
                    "token": "jira-tok",
                    "fields": {"site": "acme", "email": "j@acme.test"}
                }
            },
            "accounts": [
                {"accountId": "a-1", "token": "second"},
                {
                    "tracker": "jira",
                    "accountId": "j-1",
                    "token": "jira-tok-2",
                    "fields": {"site": "other", "email": "o@acme.test"}
                }
            ]
        });
        assert_eq!(
            binding_token(&record, &json!({"tracker": "linear"})),
            Some("first")
        );
        assert_eq!(
            binding_token(&record, &json!({"accountId": "a-1"})),
            Some("second")
        );
        assert_eq!(binding_token(&record, &json!({"accountId": "gone"})), None);
        assert_eq!(
            binding_token(&json!({"token": "only"}), &json!({})),
            Some("only")
        );
        let jira_first = binding_credential(&record, &json!({"tracker": "jira"})).unwrap();
        assert_eq!(jira_first.token, "jira-tok");
        assert_eq!(jira_first.field("site"), Some("acme"));
        let jira_second =
            binding_credential(&record, &json!({"tracker": "jira", "accountId": "j-1"})).unwrap();
        assert_eq!(jira_second.token, "jira-tok-2");
        assert_eq!(jira_second.field("site"), Some("other"));
        assert!(
            binding_credential(&record, &json!({"tracker": "jira", "accountId": "a-1"})).is_none()
        );

        assert!(valid_account_id("0b6a3c1e-5d2f-4a8b-9c7d-1e2f3a4b5c6d"));
        assert!(!valid_account_id("-x") && !valid_account_id("Upper") && !valid_account_id(""));
        let row = with_account(
            json!({"tracker": "linear", "credential": {}, "connected": true}),
            Some("a-1"),
        );
        assert_eq!(
            row.as_object().unwrap().keys().collect::<Vec<_>>(),
            ["tracker", "credential", "accountId", "connected"]
        );
    }

    #[test]
    fn enable_jira_tracker_defaults_to_false_for_phase_1_ci() {
        const { assert!(!ENABLE_JIRA_TRACKER) };
    }
}

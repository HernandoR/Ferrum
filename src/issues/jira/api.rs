//! Jira Cloud REST API v3 client, signed with account email and API token.

use super::super::{error, trimmed};
use crate::{issues::trackers::StoredCredential, provider_rpc::Reply};
use base64::Engine as _;
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};

const URI_COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'!')
    .remove(b'~')
    .remove(b'*')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')');
use regex::Regex;
use reqwest::Method;
use serde_json::{json, Value};
use std::{sync::LazyLock, time::Duration};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const PAGE: usize = 100;
/// Pages read of a list that only feeds a picker; past it the list is reported truncated.
const MAX_PAGES: usize = 5;
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

const ISSUE_FIELDS: [&str; 9] = [
    "summary",
    "status",
    "project",
    "reporter",
    "assignee",
    "labels",
    "created",
    "updated",
    "resolutiondate",
];

pub(super) fn fail(op: &str, call: &str, reason: &str, detail: &str) -> Value {
    fail_with_retry(op, call, reason, detail, None)
}

pub(super) fn fail_with_retry(
    op: &str,
    call: &str,
    reason: &str,
    detail: &str,
    retry_at: Option<u64>,
) -> Value {
    let cause =
        json!({"name":"IssueTrackerError","message":format!("jira failed in {call}: {detail}")});
    if reason == "unauthenticated" {
        return json!({
            "_tag": "IssueUnavailableError",
            "reason": "unauthenticated",
            "tracker": "jira",
            "cause": cause,
        });
    }
    let mut result = error(op, detail);
    if matches!(reason, "not-found" | "rate-limited") {
        result["reason"] = json!(reason);
    }
    if let Some(ms) = retry_at {
        result["retryAt"] = json!(ms);
    }
    result["cause"] = cause;
    result
}

/// `acme`, `acme.atlassian.net` or any page of the site, as the origin requests go to.
/// Https only: the email and token ride on every request.
pub(crate) fn site_origin(site: &str) -> Option<String> {
    static SUBDOMAIN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[A-Za-z0-9-]+$").unwrap());
    static HAS_SCHEME: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[A-Za-z][A-Za-z0-9+.-]*://").unwrap());

    let trimmed = site.trim();
    if trimmed.is_empty() {
        return None;
    }
    let named = if SUBDOMAIN.is_match(trimmed) {
        format!("{trimmed}.atlassian.net")
    } else {
        trimmed.to_owned()
    };
    let raw = if HAS_SCHEME.is_match(&named) {
        named
    } else {
        format!("https://{named}")
    };
    let parsed = url::Url::parse(&raw).ok()?;
    if parsed.scheme() != "https" {
        return None;
    }
    let host = parsed.host_str()?;
    if !host.contains('.') {
        return None;
    }
    Some(parsed.origin().ascii_serialization())
}

pub(crate) fn site_hostname(site: &str) -> Option<String> {
    let origin = site_origin(site)?;
    url::Url::parse(&origin)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
}

fn encode_segment(value: &str) -> String {
    utf8_percent_encode(value, URI_COMPONENT).to_string()
}

fn retry_after_ms(value: Option<&str>) -> Option<u64> {
    let raw = value?.trim();
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let seconds = raw.parse::<u64>().ok()?;
    let now = u64::try_from(crate::platform::now_ms()).ok()?;
    now.checked_add(seconds.checked_mul(1_000)?)
}

fn refusal_message(body: &[u8]) -> Option<String> {
    let parsed = serde_json::from_slice::<Value>(body).ok()?;
    if let Some(messages) = parsed["errorMessages"].as_array() {
        for message in messages {
            if let Some(text) = trimmed(message) {
                return Some(text.to_owned());
            }
        }
    }
    if let Some(errors) = parsed["errors"].as_object() {
        for value in errors.values() {
            if let Some(text) = trimmed(value) {
                return Some(text.to_owned());
            }
        }
    }
    trimmed(&parsed["message"]).map(str::to_owned)
}

pub(super) struct JiraClient<'a> {
    op: &'a str,
    origin: String,
    transport_origin: String,
    auth_header: String,
    client: reqwest::Client,
}

impl<'a> JiraClient<'a> {
    pub(super) fn new(
        op: &'a str,
        call: &str,
        credential: Option<&StoredCredential>,
        transport_override: Option<&str>,
    ) -> Result<Self, Value> {
        let cred = credential.ok_or_else(|| {
            fail(
                op,
                call,
                "unauthenticated",
                "Jira is not connected on this server.",
            )
        })?;
        let site = cred.field("site").unwrap_or("");
        let email = cred.field("email").map(str::trim).unwrap_or("");
        let origin = site_origin(site).ok_or_else(|| {
            fail(
                op,
                call,
                "unauthenticated",
                "Enter the Jira site as yourteam.atlassian.net.",
            )
        })?;
        if email.is_empty() {
            return Err(fail(
                op,
                call,
                "unauthenticated",
                "Enter the Jira account's email.",
            ));
        }
        let client = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| fail(op, call, "failed", "Jira could not be reached."))?;
        let auth_raw = format!("{email}:{}", cred.token);
        let auth_header = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(auth_raw.as_bytes())
        );
        let transport_origin = transport_override
            .map(|o| o.trim_end_matches('/').to_owned())
            .unwrap_or_else(|| origin.clone());
        Ok(Self {
            op,
            origin,
            transport_origin,
            auth_header,
            client,
        })
    }

    pub(super) fn origin(&self) -> &str {
        &self.origin
    }

    async fn send(
        &self,
        call: &str,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<Value>,
        expect_void: bool,
    ) -> Reply {
        let bad = |reason: &str, detail: &str| fail(self.op, call, reason, detail);
        let mut url = url::Url::parse(&format!("{}{path}", self.transport_origin))
            .map_err(|_| bad("failed", "Jira could not be reached."))?;
        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in query {
                pairs.append_pair(k, v);
            }
        }
        let mut req = self
            .client
            .request(method, url)
            .header("accept", "application/json")
            .header("authorization", &self.auth_header);
        if let Some(payload) = body {
            req = req.json(&payload);
        }
        let mut response = req
            .send()
            .await
            .map_err(|_| bad("failed", "Jira could not be reached."))?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|h| h.to_str().ok())
            .map(str::to_owned);
        let mut content = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| bad("failed", "Jira could not be reached."))?
        {
            if content.len().saturating_add(chunk.len()) > MAX_BODY_BYTES {
                return Err(bad("failed", "Jira returned an unexpected body."));
            }
            content.extend_from_slice(&chunk);
        }
        if !(200..300).contains(&status) {
            let said = refusal_message(&content);
            if status == 429 {
                return Err(fail_with_retry(
                    self.op,
                    call,
                    "rate-limited",
                    "Jira's rate limit was reached.",
                    retry_after_ms(retry_after.as_deref()),
                ));
            }
            if status == 401 {
                return Err(bad(
                    "unauthenticated",
                    "Jira rejected the email or API token.",
                ));
            }
            if status == 404 {
                return Err(bad(
                    "not-found",
                    said.as_deref()
                        .unwrap_or("Jira has nothing at that address."),
                ));
            }
            let default_msg = if status == 403 {
                "This Jira account is not allowed to do that.".to_owned()
            } else {
                format!("Jira returned HTTP {status}.")
            };
            return Err(bad("failed", said.as_deref().unwrap_or(&default_msg)));
        }
        if status == 204 || expect_void {
            return Ok(Value::Null);
        }
        serde_json::from_slice::<Value>(&content)
            .map_err(|_| bad("failed", "Jira returned an unexpected body."))
    }

    pub(super) async fn myself(&self) -> Reply {
        let user = self
            .send(
                "myself",
                Method::GET,
                "/rest/api/3/myself",
                &[],
                None,
                false,
            )
            .await?;
        if !user["accountId"].is_string() {
            return Err(fail(
                self.op,
                "myself",
                "failed",
                "Jira returned an unexpected body.",
            ));
        }
        Ok(user)
    }

    pub(super) async fn projects(&self) -> Result<Vec<(String, String)>, Value> {
        let mut items = Vec::new();
        for page in 0..MAX_PAGES {
            let start_at = page * PAGE;
            let data = self
                .send(
                    "projects",
                    Method::GET,
                    "/rest/api/3/project/search",
                    &[
                        ("startAt", start_at.to_string()),
                        ("maxResults", PAGE.to_string()),
                        ("orderBy", "name".to_owned()),
                    ],
                    None,
                    false,
                )
                .await?;
            let values = data["values"].as_array().ok_or_else(|| {
                fail(
                    self.op,
                    "projects",
                    "failed",
                    "Jira returned an unexpected body.",
                )
            })?;
            for entry in values {
                let key = entry["key"].as_str().ok_or_else(|| {
                    fail(
                        self.op,
                        "projects",
                        "failed",
                        "Jira returned an unexpected body.",
                    )
                })?;
                let name = entry["name"].as_str().ok_or_else(|| {
                    fail(
                        self.op,
                        "projects",
                        "failed",
                        "Jira returned an unexpected body.",
                    )
                })?;
                items.push((key.to_owned(), name.to_owned()));
            }
            if values.len() < PAGE {
                break;
            }
        }
        Ok(items)
    }

    pub(super) async fn search(
        &self,
        jql: &str,
        limit: u64,
        page_token: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>), Value> {
        let mut body = json!({
            "jql": jql,
            "maxResults": limit,
            "fields": ISSUE_FIELDS,
        });
        if let Some(token) = page_token {
            body["nextPageToken"] = json!(token);
        }
        let data = self
            .send(
                "search",
                Method::POST,
                "/rest/api/3/search/jql",
                &[],
                Some(body),
                false,
            )
            .await?;
        let issues = data["issues"]
            .as_array()
            .ok_or_else(|| {
                fail(
                    self.op,
                    "search",
                    "failed",
                    "Jira returned an unexpected body.",
                )
            })?
            .clone();
        let next_page_token = data["nextPageToken"].as_str().map(str::to_owned);
        Ok((issues, next_page_token))
    }

    pub(super) async fn get_issue(&self, key: &str) -> Reply {
        let mut fields = ISSUE_FIELDS.join(",");
        fields.push_str(",description");
        let issue = self
            .send(
                "getIssue",
                Method::GET,
                &format!("/rest/api/3/issue/{}", encode_segment(key)),
                &[
                    ("fields", fields),
                    ("expand", "transitions,changelog".to_owned()),
                ],
                None,
                false,
            )
            .await?;
        if !issue["key"].is_string() || !issue["fields"]["summary"].is_string() {
            return Err(fail(
                self.op,
                "getIssue",
                "failed",
                "Jira returned an unexpected body.",
            ));
        }
        Ok(issue)
    }

    pub(super) async fn get_comments(
        &self,
        key: &str,
        start_at: u64,
        limit: u64,
    ) -> Result<(Vec<Value>, u64), Value> {
        let data = self
            .send(
                "getComments",
                Method::GET,
                &format!("/rest/api/3/issue/{}/comment", encode_segment(key)),
                &[
                    ("startAt", start_at.to_string()),
                    ("maxResults", limit.to_string()),
                    ("orderBy", "-created".to_owned()),
                ],
                None,
                false,
            )
            .await?;
        let comments = data["comments"]
            .as_array()
            .ok_or_else(|| {
                fail(
                    self.op,
                    "getComments",
                    "failed",
                    "Jira returned an unexpected body.",
                )
            })?
            .clone();
        let total = data["total"].as_u64().ok_or_else(|| {
            fail(
                self.op,
                "getComments",
                "failed",
                "Jira returned an unexpected body.",
            )
        })?;
        Ok((comments, total))
    }

    pub(super) async fn permissions(&self, key: &str, names: &[&str]) -> Reply {
        let data = self
            .send(
                "permissions",
                Method::GET,
                "/rest/api/3/mypermissions",
                &[
                    ("issueKey", key.to_owned()),
                    ("permissions", names.join(",")),
                ],
                None,
                false,
            )
            .await?;
        let map = data["permissions"].as_object().ok_or_else(|| {
            fail(
                self.op,
                "permissions",
                "failed",
                "Jira returned an unexpected body.",
            )
        })?;
        let mut out = serde_json::Map::new();
        for name in names {
            let allowed = map
                .get(*name)
                .and_then(|entry| entry["havePermission"].as_bool())
                .unwrap_or(false);
            out.insert((*name).to_owned(), json!(allowed));
        }
        Ok(Value::Object(out))
    }

    pub(super) async fn issue_types(
        &self,
        project: &str,
    ) -> Result<Vec<(String, String, bool)>, Value> {
        let data = self
            .send(
                "issueTypes",
                Method::GET,
                &format!(
                    "/rest/api/3/issue/createmeta/{}/issuetypes",
                    encode_segment(project)
                ),
                &[("maxResults", PAGE.to_string())],
                None,
                false,
            )
            .await?;
        let types = data["issueTypes"].as_array().ok_or_else(|| {
            fail(
                self.op,
                "issueTypes",
                "failed",
                "Jira returned an unexpected body.",
            )
        })?;
        let mut out = Vec::with_capacity(types.len());
        for item in types {
            let id = item["id"].as_str().ok_or_else(|| {
                fail(
                    self.op,
                    "issueTypes",
                    "failed",
                    "Jira returned an unexpected body.",
                )
            })?;
            let name = item["name"].as_str().ok_or_else(|| {
                fail(
                    self.op,
                    "issueTypes",
                    "failed",
                    "Jira returned an unexpected body.",
                )
            })?;
            let subtask = item["subtask"].as_bool().unwrap_or(false);
            out.push((id.to_owned(), name.to_owned(), subtask));
        }
        Ok(out)
    }

    pub(super) async fn create_issue(&self, fields: Value) -> Result<String, Value> {
        let data = self
            .send(
                "createIssue",
                Method::POST,
                "/rest/api/3/issue",
                &[],
                Some(json!({"fields": fields})),
                false,
            )
            .await?;
        let key = data["key"].as_str().ok_or_else(|| {
            fail(
                self.op,
                "createIssue",
                "failed",
                "Jira returned an unexpected body.",
            )
        })?;
        Ok(key.to_owned())
    }

    pub(super) async fn update_issue(&self, key: &str, fields: Value) -> Result<(), Value> {
        self.send(
            "updateIssue",
            Method::PUT,
            &format!("/rest/api/3/issue/{}", encode_segment(key)),
            &[],
            Some(json!({"fields": fields})),
            true,
        )
        .await?;
        Ok(())
    }

    pub(super) async fn transition(&self, key: &str, id: &str) -> Result<(), Value> {
        self.send(
            "transition",
            Method::POST,
            &format!("/rest/api/3/issue/{}/transitions", encode_segment(key)),
            &[],
            Some(json!({"transition": {"id": id}})),
            true,
        )
        .await?;
        Ok(())
    }

    pub(super) async fn add_comment(
        &self,
        key: &str,
        body: Value,
        audience: Option<&str>,
    ) -> Result<(), Value> {
        let issue = self
            .send(
                "addComment",
                Method::GET,
                &format!("/rest/api/3/issue/{}", encode_segment(key)),
                &[("fields", "project".to_owned())],
                None,
                false,
            )
            .await?;
        if !issue["fields"].is_object() {
            return Err(fail(
                self.op,
                "addComment",
                "failed",
                "Jira returned an unexpected body.",
            ));
        }
        let service_desk = issue["fields"]["project"]["projectTypeKey"] == "service_desk";
        if !service_desk && audience == Some("internal") {
            return Err(fail(
                self.op,
                "addComment",
                "failed",
                &format!(
                    "{key} is not in a Service Management project, so it has no internal notes."
                ),
            ));
        }
        let payload = if service_desk {
            json!({
                "body": body,
                "properties": [
                    {
                        "key": "sd.public.comment",
                        "value": { "internal": audience != Some("public") },
                    }
                ],
            })
        } else {
            json!({"body": body})
        };
        self.send(
            "addComment",
            Method::POST,
            &format!("/rest/api/3/issue/{}/comment", encode_segment(key)),
            &[],
            Some(payload),
            true,
        )
        .await?;
        Ok(())
    }

    pub(super) async fn labels(&self) -> Result<(Vec<String>, bool), Value> {
        let mut names = Vec::new();
        for page in 0..MAX_PAGES {
            let start_at = page * PAGE;
            let data = self
                .send(
                    "labels",
                    Method::GET,
                    "/rest/api/3/label",
                    &[
                        ("startAt", start_at.to_string()),
                        ("maxResults", PAGE.to_string()),
                    ],
                    None,
                    false,
                )
                .await?;
            let values = data["values"].as_array().ok_or_else(|| {
                fail(
                    self.op,
                    "labels",
                    "failed",
                    "Jira returned an unexpected body.",
                )
            })?;
            for value in values {
                if let Some(name) = value.as_str() {
                    names.push(name.to_owned());
                } else {
                    return Err(fail(
                        self.op,
                        "labels",
                        "failed",
                        "Jira returned an unexpected body.",
                    ));
                }
            }
            if values.len() < PAGE {
                return Ok((names, false));
            }
        }
        Ok((names, true))
    }

    pub(super) async fn assignable(
        &self,
        project: &str,
        filter: Option<(&str, &str)>,
    ) -> Result<(Vec<Value>, bool), Value> {
        let mut users = Vec::new();
        for page in 0..MAX_PAGES {
            let start_at = page * PAGE;
            let mut query = vec![
                ("project", project.to_owned()),
                ("startAt", start_at.to_string()),
                ("maxResults", PAGE.to_string()),
            ];
            if let Some((k, v)) = filter {
                query.push((k, v.to_owned()));
            }
            let data = self
                .send(
                    "assignable",
                    Method::GET,
                    "/rest/api/3/user/assignable/search",
                    &query,
                    None,
                    false,
                )
                .await?;
            let batch = data.as_array().ok_or_else(|| {
                fail(
                    self.op,
                    "assignable",
                    "failed",
                    "Jira returned an unexpected body.",
                )
            })?;
            // Jira drops users the caller may not see after paging, so only an empty page ends it.
            if batch.is_empty() {
                return Ok((users, false));
            }
            users.extend(batch.iter().cloned());
        }
        Ok((users, true))
    }

    pub(super) async fn find_users(&self, query: &str) -> Result<Vec<Value>, Value> {
        let data = self
            .send(
                "findUsers",
                Method::GET,
                "/rest/api/3/user/search",
                &[("query", query.to_owned()), ("maxResults", "20".to_owned())],
                None,
                false,
            )
            .await?;
        data.as_array().cloned().ok_or_else(|| {
            fail(
                self.op,
                "findUsers",
                "failed",
                "Jira returned an unexpected body.",
            )
        })
    }
}

//! Jira Cloud as a standalone issue tracker. A scope is a project key (`ENG`)
//! and an issue key its own (`ENG-123`). A status is closed when its category is
//! Done. An issue moves only along the transitions its workflow offers from where
//! it stands, so those are the states a detail lists.

use super::{error, trimmed, unsupported};
use crate::{
    issues::trackers::{account_credential, binding_credential, binding_scopes, StoredCredential},
    provider_rpc::Reply,
    AppState, Project,
};
use indexmap::{IndexMap, IndexSet};
use regex::Regex;
use serde_json::{json, Value};
use std::sync::LazyLock;

pub(crate) mod adf;
pub(crate) mod api;

use adf::{adf_to_markdown, has_unwritable_content, markdown_to_adf};
use api::{fail, site_hostname, JiraClient};

pub(crate) const HOST: &str = "atlassian.net";
const COMMENTS_PAGE: u64 = 50;
const CATEGORY_ORDER: [&str; 3] = ["new", "indeterminate", "done"];

pub(crate) fn capabilities() -> Value {
    json!({
        "create": true,
        "edit": true,
        "comment": true,
        "labels": true,
        "assignees": true,
        "reactions": false,
        "templates": false,
        "linkedPullRequests": false,
        "events": true,
        "search": true,
        "internalComments": true,
    })
}

pub(crate) fn descriptor() -> Value {
    json!({
        "tracker": "jira",
        "displayName": "Jira",
        "host": HOST,
        "scopeNoun": "project",
        "credential": {
            "label": "API token",
            "helpUrl": "https://id.atlassian.com/manage-profile/security/api-tokens",
            "fields": [
                { "key": "site", "label": "Site", "placeholder": "yourteam.atlassian.net" },
                { "key": "email", "label": "Account email", "placeholder": "you@example.com" },
            ],
        },
    })
}

fn everything() -> Value {
    json!({
        "setState": true,
        "comment": true,
        "edit": true,
        "labels": true,
        "assignees": true,
    })
}

#[cfg(test)]
use crate::mcp_oauth::{parse_jira_issue_url, JiraIssueLink};

/// Jira writes `+0000` where ISO 8601 has `+00:00`.
pub(crate) fn iso(value: &str) -> String {
    let spelled = if value.len() >= 5 {
        let split = value.len() - 5;
        let tail = &value.as_bytes()[split..];
        if matches!(tail[0], b'+' | b'-')
            && tail[1].is_ascii_digit()
            && tail[2].is_ascii_digit()
            && tail[3].is_ascii_digit()
            && tail[4].is_ascii_digit()
        {
            format!(
                "{}{}:{}",
                &value[..split],
                &value[split..split + 3],
                &value[split + 3..]
            )
        } else {
            value.to_owned()
        }
    } else {
        value.to_owned()
    };
    let Ok(dt) =
        time::OffsetDateTime::parse(&spelled, &time::format_description::well_known::Rfc3339)
    else {
        return value.to_owned();
    };
    let utc = dt.to_offset(time::UtcOffset::UTC);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        utc.year(),
        u8::from(utc.month()),
        utc.day(),
        utc.hour(),
        utc.minute(),
        utc.second(),
        utc.millisecond(),
    )
}

fn is_closed(status: &Value) -> bool {
    status["statusCategory"]["key"] == "done"
}

fn to_state(status: &Value) -> Value {
    json!({
        "category": if is_closed(status) { "closed" } else { "open" },
        "name": status["name"].as_str().unwrap_or(""),
    })
}

fn to_actor(user: &Value) -> Value {
    let account_id = user["accountId"].as_str().unwrap_or("");
    let login = trimmed(&user["displayName"]).unwrap_or(account_id);
    let mut out = serde_json::Map::new();
    if user["accountType"] == "app" {
        out.insert("isBot".into(), json!(true));
    }
    out.insert("login".into(), json!(login));
    out.insert("name".into(), user["displayName"].clone());
    out.insert(
        "avatarUrl".into(),
        user["avatarUrls"]["48x48"]
            .as_str()
            .map(|u| json!(u))
            .unwrap_or(Value::Null),
    );
    Value::Object(out)
}

fn actor_of(user: &Value) -> Value {
    if user.is_object() {
        to_actor(user)
    } else {
        Value::Null
    }
}

fn to_summary(issue: &Value, origin: &str, comment_count: u64) -> Value {
    let key = issue["key"].as_str().unwrap_or("");
    let fields = &issue["fields"];
    let status = &fields["status"];
    let closed_at = if is_closed(status) {
        fields["resolutiondate"]
            .as_str()
            .map(|s| json!(iso(s)))
            .unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    let assignees = if fields["assignee"].is_object() {
        vec![to_actor(&fields["assignee"])]
    } else {
        Vec::new()
    };
    let labels: Vec<Value> = fields["labels"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|name| json!({"name": name, "color": null}))
        .collect();
    json!({
        "key": key,
        "displayKey": key,
        "title": fields["summary"].as_str().unwrap_or(""),
        "url": format!("{origin}/browse/{key}"),
        "author": actor_of(&fields["reporter"]),
        "state": to_state(status),
        "createdAt": iso(fields["created"].as_str().unwrap_or("")),
        "updatedAt": iso(fields["updated"].as_str().unwrap_or("")),
        "closedAt": closed_at,
        "assignees": assignees,
        "labels": labels,
        "commentCount": comment_count,
    })
}

fn to_states(issue: &Value) -> Vec<Value> {
    let transitions = issue["transitions"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if transitions.is_empty() {
        return Vec::new();
    }
    let mut by_name: IndexMap<String, &Value> = IndexMap::new();
    let current = &issue["fields"]["status"];
    if let Some(name) = current["name"].as_str() {
        by_name.insert(name.to_owned(), current);
    }
    for transition in transitions {
        let to = &transition["to"];
        if let Some(name) = to["name"].as_str() {
            by_name.insert(name.to_owned(), to);
        }
    }
    let rank = |status: &Value| {
        let key = status["statusCategory"]["key"].as_str().unwrap_or("");
        CATEGORY_ORDER.iter().position(|k| *k == key).unwrap_or(1)
    };
    let mut ordered: Vec<&Value> = by_name.into_values().collect();
    ordered.sort_by_key(|status| rank(status));
    ordered.into_iter().map(to_state).collect()
}

fn to_comment(comment: &Value, issue_url: &str) -> Value {
    let id = comment["id"].as_str().unwrap_or("");
    let mut out = json!({
        "id": id,
        "author": actor_of(&comment["author"]),
        "body": adf_to_markdown(&comment["body"]),
        "createdAt": iso(comment["created"].as_str().unwrap_or("")),
        "url": format!("{issue_url}?focusedCommentId={id}"),
    });
    if comment["jsdPublic"] == false {
        out["internal"] = json!(true);
    }
    out
}

fn words(value: Option<&str>) -> IndexSet<&str> {
    value
        .unwrap_or("")
        .split_whitespace()
        .filter(|w| !w.is_empty())
        .collect()
}

fn to_events(histories: &[Value]) -> Vec<Value> {
    let mut events = Vec::new();
    for entry in histories {
        let entry_id = entry["id"].as_str().unwrap_or("");
        let actor = actor_of(&entry["author"]);
        let created_at = iso(entry["created"].as_str().unwrap_or(""));
        let items = entry["items"].as_array().map(Vec::as_slice).unwrap_or(&[]);
        let resolution = items.iter().find(|item| item["field"] == "resolution");
        let mut add = |kind: &str, detail: Option<&str>, suffix: String| {
            let trimmed_detail = detail.map(str::trim).filter(|s| !s.is_empty());
            events.push(json!({
                "id": format!("{entry_id}:{suffix}"),
                "kind": kind,
                "actor": actor,
                "createdAt": created_at,
                "detail": trimmed_detail,
            }));
        };
        for (index, item) in items.iter().enumerate() {
            let from = item["fromString"].as_str();
            let to = item["toString"].as_str();
            match item["field"].as_str() {
                Some("status") => {
                    let kind = match resolution {
                        None => "state-changed",
                        Some(res) if res["toString"].is_string() => "closed",
                        Some(_) => "reopened",
                    };
                    add(kind, to, format!("status{index}"));
                }
                Some("labels") => {
                    let before = words(from);
                    let after = words(to);
                    for label in &after {
                        if !before.contains(label) {
                            add("labeled", Some(label), format!("label+{label}"));
                        }
                    }
                    for label in &before {
                        if !after.contains(label) {
                            add("unlabeled", Some(label), format!("label-{label}"));
                        }
                    }
                }
                Some("assignee") => {
                    if let Some(from) = from {
                        add("unassigned", Some(from), format!("unassigned{index}"));
                    }
                    if let Some(to) = to {
                        add("assigned", Some(to), format!("assigned{index}"));
                    }
                }
                Some("summary") => {
                    if let Some(to) = to {
                        add("renamed", Some(to), format!("summary{index}"));
                    }
                }
                _ => {}
            }
        }
    }
    events
}

/// A JQL string literal.
fn quoted(value: &str) -> String {
    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
}

fn involvement_clause(involvement: &str) -> Option<&'static str> {
    match involvement {
        "assigned" => Some("assignee = currentUser()"),
        "authored" => Some("reporter = currentUser()"),
        "mentioned" => Some("watcher = currentUser()"),
        _ => None,
    }
}

fn same_text(a: Option<&str>, b: &str) -> bool {
    a.is_some_and(|v| v.trim().to_lowercase() == b.trim().to_lowercase())
}

fn matches_user(user: &Value, named: &str) -> bool {
    user["accountId"].as_str() == Some(named)
        || same_text(user["displayName"].as_str(), named)
        || same_text(user["emailAddress"].as_str(), named)
}

fn project_key(scope: &str) -> String {
    scope.trim().to_ascii_uppercase()
}

fn not_found(op: &str, call: &str) -> Value {
    fail(
        op,
        call,
        "not-found",
        "Jira has no issue by that key, or this account cannot see it.",
    )
}

pub(crate) fn require_key(op: &str, call: &str, key: &str) -> Result<String, Value> {
    static KEY: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[A-Z][A-Z0-9_]*-[1-9][0-9]*$").unwrap());
    let normalized = key.trim().to_ascii_uppercase();
    if KEY.is_match(&normalized) {
        Ok(normalized)
    } else {
        Err(not_found(op, call))
    }
}

fn require_project_key(op: &str, call: &str, scope: &str, key: &str) -> Result<String, Value> {
    let key = require_key(op, call, key)?;
    let project = project_key(scope);
    if !key.starts_with(&format!("{project}-")) {
        return Err(fail(
            op,
            call,
            "failed",
            &format!("{key} does not belong to Jira project {project}."),
        ));
    }
    Ok(key)
}

fn label_names(op: &str, call: &str, labels: &[Value]) -> Result<Vec<String>, Value> {
    let mut out = Vec::with_capacity(labels.len());
    for value in labels {
        let raw = value.as_str().unwrap_or("");
        let clean = raw.trim();
        if clean.chars().any(char::is_whitespace) {
            return Err(fail(
                op,
                call,
                "failed",
                &format!("A Jira label has no spaces: \"{raw}\"."),
            ));
        }
        out.push(clean.to_owned());
    }
    Ok(out)
}

fn require_account_id(op: &str, call: &str, user: &Value) -> Result<String, Value> {
    user["accountId"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| fail(op, call, "failed", "Jira returned an unexpected body."))
}

async fn resolve_account_id(
    api: &JiraClient<'_>,
    op: &str,
    call: &str,
    scope: &str,
    assignees: &[Value],
) -> Result<Option<String>, Value> {
    let Some(first_val) = assignees.first() else {
        return Ok(None);
    };
    if assignees.len() > 1 {
        return Err(fail(
            op,
            call,
            "failed",
            "A Jira issue has one assignee at most.",
        ));
    }
    let first = first_val.as_str().unwrap_or("");
    let project = project_key(scope);
    let (users, _) = api.assignable(&project, None).await?;
    if let Some(found) = users.iter().find(|user| matches_user(user, first)) {
        return Ok(Some(require_account_id(op, call, found)?));
    }
    let found_users = api.find_users(first).await?;
    if let Some(found) = found_users.iter().find(|user| matches_user(user, first)) {
        return Ok(Some(require_account_id(op, call, found)?));
    }
    if !first.chars().any(|c| c.is_whitespace() || c == '@') {
        let (by_id, _) = api.assignable(&project, Some(("accountId", first))).await?;
        if let Some(found) = by_id.iter().find(|user| user["accountId"] == first) {
            return Ok(Some(require_account_id(op, call, found)?));
        }
    }
    Err(fail(
        op,
        call,
        "failed",
        &format!("\"{first}\" cannot be assigned issues in this Jira project."),
    ))
}

async fn transport_override(state: &AppState) -> Option<String> {
    #[cfg(test)]
    {
        state.issues.lock().await.jira_transport_origin.clone()
    }
    #[cfg(not(test))]
    {
        let _ = state;
        None
    }
}

pub(super) async fn probe(state: &AppState, credential: &StoredCredential) -> Reply {
    let transport = transport_override(state).await;
    let api = JiraClient::new("probe", "probe", Some(credential), transport.as_deref())?;
    let (me, projects) = tokio::try_join!(api.myself(), api.projects())?;
    let account = trimmed(&me["displayName"])
        .or_else(|| trimmed(&me["emailAddress"]))
        .or_else(|| trimmed(&me["accountId"]))
        .unwrap_or("unknown");
    let workspace = credential.field("site").and_then(site_hostname);
    let scopes: Vec<Value> = projects
        .into_iter()
        .filter(|(key, name)| !key.trim().is_empty() && !name.trim().is_empty())
        .map(|(key, name)| json!({"key": key, "name": name}))
        .collect();
    let mut out = json!({
        "account": account,
        "scopes": scopes,
    });
    if let Some(workspace) = workspace {
        out["workspace"] = json!(workspace);
    }
    Ok(out)
}

/// `viewerKey`: an added account reads its own viewer.
pub(super) fn viewer_key(binding: &Value) -> String {
    match binding["accountId"].as_str() {
        None => HOST.to_owned(),
        Some(id) => format!("{HOST} {id}"),
    }
}

pub(super) async fn page(
    state: &AppState,
    cfg: &Value,
    project: &Project,
    scope: &str,
    input: &Value,
    cursor: &Value,
    viewers: &mut Value,
) -> Reply {
    let binding = &cfg["bindings"][&project.id];
    let credential = binding_credential(cfg, binding);
    let transport = transport_override(state).await;
    let api = JiraClient::new(
        "list",
        "listIssues",
        credential.as_ref(),
        transport.as_deref(),
    )?;
    let proj_key = project_key(scope);
    let involvement = input["involvement"].as_str().unwrap_or("all");
    if matches!(involvement, "assigned" | "authored" | "mentioned") {
        let vkey = viewer_key(binding);
        if viewers[&vkey].is_null() {
            let me = api.myself().await?;
            viewers[&vkey] = to_actor(&me)["login"].clone();
        }
    }
    let assignee = match trimmed(&input["assignee"]) {
        None => None,
        Some(named) => {
            let users = api.find_users(named).await?;
            let id = users
                .iter()
                .find(|user| same_text(user["displayName"].as_str(), named))
                .and_then(|user| user["accountId"].as_str())
                .unwrap_or(named);
            Some(id.to_owned())
        }
    };
    let query_str = trimmed(&input["query"]);
    let reference = query_str.and_then(|q| {
        let pattern = format!(r"(?i)^(?:{}-|#)?([1-9][0-9]*)$", regex::escape(&proj_key));
        let re = Regex::new(&pattern).ok()?;
        re.captures(q)
            .and_then(|c| c.get(1).map(|m| m.as_str().to_owned()))
    });
    let state_filter = input["state"].as_str().unwrap_or("all");
    let labels: Vec<&str> = input["labels"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(trimmed)
        .collect();
    let sort_col = if input["sort"] == "created" {
        "created"
    } else {
        "updated"
    };
    let build_jql = |with_reference: bool| {
        let mut clauses = vec![format!("project = {}", quoted(&proj_key))];
        if state_filter != "all" {
            let op = if state_filter == "closed" { "=" } else { "!=" };
            clauses.push(format!("statusCategory {op} Done"));
        }
        if let Some(clause) = involvement_clause(involvement) {
            clauses.push(clause.to_owned());
        }
        if let Some(ref assignee_id) = assignee {
            clauses.push(format!("assignee = {}", quoted(assignee_id)));
        }
        for label in &labels {
            clauses.push(format!("labels = {}", quoted(label)));
        }
        if let Some(q) = query_str {
            if let (true, Some(num)) = (with_reference, &reference) {
                clauses.push(format!(
                    "(text ~ {} OR key = {})",
                    quoted(q),
                    quoted(&format!("{proj_key}-{num}"))
                ));
            } else {
                clauses.push(format!("text ~ {}", quoted(q)));
            }
        }
        format!("{} ORDER BY {sort_col} DESC", clauses.join(" AND "))
    };
    let limit = input["limit"].as_u64().unwrap_or(50).clamp(1, 200);
    let page_token = cursor.as_str();
    let (issues, next_page_token) = match api.search(&build_jql(true), limit, page_token).await {
        Ok(res) => res,
        Err(err)
            if reference.is_some()
                && err["_tag"] == "IssueOperationError"
                && err.get("reason").is_none() =>
        {
            api.search(&build_jql(false), limit, page_token).await?
        }
        Err(err) => return Err(err),
    };
    let origin = api.origin();
    let entries: Vec<Value> = issues
        .iter()
        .map(|issue| {
            let mut row = json!({
                "tracker": "jira",
                "host": HOST,
                "scope": scope,
            });
            let summary = to_summary(issue, origin, 0);
            if let (Some(dest), Some(src)) = (row.as_object_mut(), summary.as_object()) {
                dest.extend(src.clone());
            }
            row["projectId"] = json!(project.id);
            row["projectTitle"] = json!(project.name);
            row
        })
        .collect();
    Ok(json!({
        "entries": entries,
        "cursor": next_page_token,
    }))
}

pub(super) async fn run(state: &AppState, project: &Project, op: &str, input: &Value) -> Reply {
    if input["host"]
        .as_str()
        .is_some_and(|h| !h.trim().eq_ignore_ascii_case(HOST))
    {
        return Err(unsupported());
    }
    let cfg = super::linear::record(state).await?;
    let binding = &cfg["bindings"][&project.id];
    let scope = trimmed(&input["scope"]).unwrap_or("");
    if scope.is_empty() {
        return Err(unsupported());
    }
    let (writable, credential) = if binding["tracker"] == "jira" {
        let own = binding_scopes(binding)
            .iter()
            .any(|s| s.eq_ignore_ascii_case(scope));
        (own, binding_credential(&cfg, binding))
    } else {
        // Standalone fallback (`requireStandaloneProject`): an unbound project serves Jira
        // references with the environment's first Jira credential.
        (true, account_credential(&cfg, "jira", None))
    };
    if !matches!(op, "detail" | "comments" | "candidates" | "templates") && !writable {
        return Err(json!({
            "_tag": "IssueOperationError",
            "operation": op,
            "detail": "This issue belongs to a repository outside the selected project and cannot be changed from here.",
            "reason": "read-only",
        }));
    }
    match op {
        "templates" => {
            return Err(error(op, "This tracker does not support issue templates."));
        }
        "react" => {
            return Err(error(op, "This tracker does not support reactions."));
        }
        "comment" if trimmed(&input["body"]).is_none() => {
            return Err(error(op, "A comment needs some text."));
        }
        "update"
            if ["title", "body", "labels", "assignees"]
                .iter()
                .all(|k| input.get(k).is_none_or(Value::is_null)) =>
        {
            return Err(error(op, "Nothing to change."));
        }
        _ => {}
    }
    let transport = transport_override(state).await;
    let api = JiraClient::new(op, op, credential.as_ref(), transport.as_deref())?;
    let key = input["key"].as_str().unwrap_or("");
    match op {
        "detail" => {
            let key = require_key(op, "getIssue", key)?;
            let (issue_res, comments_res, perms_res, me_res) = tokio::join!(
                api.get_issue(&key),
                api.get_comments(&key, 0, COMMENTS_PAGE),
                api.permissions(
                    &key,
                    &[
                        "TRANSITION_ISSUES",
                        "ADD_COMMENTS",
                        "EDIT_ISSUES",
                        "ASSIGN_ISSUES",
                    ],
                ),
                api.myself(),
            );
            let issue = issue_res?;
            let (comments, total) = comments_res?;
            let viewer_permissions = match perms_res {
                Ok(allowed) => json!({
                    "setState": allowed["TRANSITION_ISSUES"] == true,
                    "comment": allowed["ADD_COMMENTS"] == true,
                    "edit": allowed["EDIT_ISSUES"] == true,
                    "labels": allowed["EDIT_ISSUES"] == true,
                    "assignees": allowed["ASSIGN_ISSUES"] == true,
                }),
                Err(_) => everything(),
            };
            let viewer = me_res
                .ok()
                .map(|me| to_actor(&me)["login"].clone())
                .unwrap_or(Value::Null);
            let summary = to_summary(&issue, api.origin(), total);
            let issue_url = summary["url"].as_str().unwrap_or("");
            let rendered_comments: Vec<Value> = comments
                .iter()
                .map(|comment| to_comment(comment, issue_url))
                .collect();
            let comments_cursor = if total > comments.len() as u64 {
                json!(comments.len().to_string())
            } else {
                Value::Null
            };
            let histories = issue["changelog"]["histories"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let mut row = json!({
                "tracker": "jira",
                "host": HOST,
                "scope": scope,
            });
            if let (Some(dest), Some(src)) = (row.as_object_mut(), summary.as_object()) {
                dest.extend(src.clone());
            }
            row["projectId"] = json!(project.id);
            row["projectTitle"] = json!(project.name);
            row["writable"] = json!(writable);
            row["capabilities"] = capabilities();
            row["viewerPermissions"] = viewer_permissions;
            row["states"] = json!(to_states(&issue));
            row["viewer"] = viewer;
            row["body"] = json!(adf_to_markdown(&issue["fields"]["description"]));
            row["comments"] = json!(rendered_comments);
            if issue["fields"]["project"]["projectTypeKey"] == "service_desk" {
                row["commentAudiences"] = json!(true);
            }
            row["commentsCursor"] = comments_cursor;
            row["events"] = json!(to_events(histories));
            row["linkedPullRequests"] = json!([]);
            Ok(row)
        }
        "comments" => {
            let key = require_key(op, "getComments", key)?;
            let cursor = input["cursor"].as_str().unwrap_or("");
            let start_at = if !cursor.is_empty() && cursor.bytes().all(|b| b.is_ascii_digit()) {
                cursor.parse::<u64>().unwrap_or(0)
            } else {
                0
            };
            let (comments, total) = api.get_comments(&key, start_at, COMMENTS_PAGE).await?;
            let read = start_at.saturating_add(comments.len() as u64);
            let issue_url = format!("{}/browse/{key}", api.origin());
            let next_cursor = if !comments.is_empty() && read < total {
                json!(read.to_string())
            } else {
                Value::Null
            };
            Ok(json!({
                "comments": comments.iter().map(|c| to_comment(c, &issue_url)).collect::<Vec<_>>(),
                "nextCursor": next_cursor,
            }))
        }
        "candidates" => {
            let query = trimmed(&input["query"]);
            let proj_key = project_key(scope);
            let (labels_res, people_res) = tokio::join!(
                async {
                    if query.is_none() {
                        api.labels().await
                    } else {
                        Ok((Vec::new(), false))
                    }
                },
                api.assignable(&proj_key, query.map(|q| ("query", q))),
            );
            let (label_list, labels_truncated) = labels_res?;
            let (users, people_truncated) = people_res?;
            let labels: Vec<Value> = label_list
                .into_iter()
                .filter(|name| !name.trim().is_empty())
                .map(|name| json!({"name": name, "color": null, "description": null}))
                .collect();
            let assignees: Vec<Value> = users
                .iter()
                .map(|user| {
                    let mut actor = to_actor(user);
                    actor["id"] = user["accountId"].clone();
                    actor
                })
                .collect();
            Ok(json!({
                "labels": labels,
                "assignees": assignees,
                "assigneeSearch": true,
                "truncated": labels_truncated || people_truncated,
            }))
        }
        "create" => {
            let title = input["title"]
                .as_str()
                .filter(|t| !t.trim().is_empty())
                .ok_or_else(|| error(op, "Invalid issue creation input."))?;
            let body = input["body"]
                .as_str()
                .ok_or_else(|| error(op, "Invalid issue creation input."))?;
            let raw_labels = input["labels"]
                .as_array()
                .ok_or_else(|| error(op, "Invalid issue creation input."))?;
            let raw_assignees = input["assignees"]
                .as_array()
                .ok_or_else(|| error(op, "Invalid issue creation input."))?;
            let proj_key = project_key(scope);
            let (types, labels, assignee) = tokio::try_join!(
                api.issue_types(&proj_key),
                async { label_names(op, "create", raw_labels) },
                resolve_account_id(&api, op, "create", scope, raw_assignees),
            )?;
            let issue_type = types
                .iter()
                .find(|(_, name, _)| name == "Task")
                .or_else(|| types.iter().find(|(_, _, subtask)| !*subtask))
                .ok_or_else(|| {
                    fail(
                        op,
                        "create",
                        "failed",
                        &format!(
                            "Jira project {proj_key} has no issue type this account can create."
                        ),
                    )
                })?;
            let mut fields = json!({
                "project": {"key": proj_key},
                "issuetype": {"id": issue_type.0},
                "summary": title,
            });
            if !body.trim().is_empty() {
                fields["description"] = markdown_to_adf(body);
            }
            if !labels.is_empty() {
                fields["labels"] = json!(labels);
            }
            if let Some(account_id) = assignee {
                fields["assignee"] = json!({"accountId": account_id});
            }
            let created_key = api.create_issue(fields).await?;
            Ok(json!({
                "key": created_key,
                "displayKey": created_key,
                "url": format!("{}/browse/{created_key}", api.origin()),
            }))
        }
        "comment" => {
            let key = require_project_key(op, "comment", scope, key)?;
            let body = input["body"].as_str().unwrap_or("");
            let audience = input["audience"].as_str();
            if let Some(a) = audience {
                if !matches!(a, "internal" | "public") {
                    return Err(error(op, "Invalid comment audience."));
                }
            }
            api.add_comment(&key, markdown_to_adf(body), audience)
                .await?;
            Ok(Value::Null)
        }
        "update" => {
            let key = require_project_key(op, "update", scope, key)?;
            if input.get("body").is_some_and(Value::is_string) {
                let current = api.get_issue(&key).await?;
                if has_unwritable_content(&current["fields"]["description"]) {
                    return Err(fail(
                        op,
                        "update",
                        "failed",
                        "This description holds formatting Markdown cannot keep, such as attachments, mentions, panels or colored text. Edit it in Jira.",
                    ));
                }
            }
            let mut fields = serde_json::Map::new();
            if let Some(title) = input.get("title").and_then(Value::as_str) {
                fields.insert("summary".into(), json!(title));
            }
            if let Some(body) = input.get("body").and_then(Value::as_str) {
                fields.insert("description".into(), markdown_to_adf(body));
            }
            if let Some(raw_labels) = input.get("labels").and_then(Value::as_array) {
                fields.insert(
                    "labels".into(),
                    json!(label_names(op, "update", raw_labels)?),
                );
            }
            if let Some(raw_assignees) = input.get("assignees").and_then(Value::as_array) {
                let account_id =
                    resolve_account_id(&api, op, "update", scope, raw_assignees).await?;
                fields.insert(
                    "assignee".into(),
                    match account_id {
                        None => Value::Null,
                        Some(id) => json!({"accountId": id}),
                    },
                );
            }
            if fields.is_empty() {
                return Err(error(op, "Nothing to change."));
            }
            api.update_issue(&key, Value::Object(fields)).await?;
            Ok(Value::Null)
        }
        "setState" => {
            let key = require_project_key(op, "setState", scope, key)?;
            let wanted_state = input["state"].as_str().unwrap_or("");
            let issue = api.get_issue(&key).await?;
            let current_status = issue["fields"]["status"]["name"].as_str().unwrap_or("");
            if current_status == wanted_state {
                return Ok(Value::Null);
            }
            let transitions = issue["transitions"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let named = transitions.iter().find(|t| t["name"] == wanted_state);
            let reaching: Vec<&Value> = transitions
                .iter()
                .filter(|t| t["to"]["name"] == wanted_state)
                .collect();
            if named.is_none() && reaching.len() > 1 {
                let names: Vec<String> = reaching
                    .iter()
                    .filter_map(|t| t["name"].as_str())
                    .map(|n| format!("\"{n}\""))
                    .collect();
                return Err(fail(
                    op,
                    "setState",
                    "failed",
                    &format!(
                        "Several moves reach \"{wanted_state}\": {}. Name the move to make.",
                        names.join(", ")
                    ),
                ));
            }
            let wanted = named.or_else(|| reaching.first().copied()).ok_or_else(|| {
                fail(
                    op,
                    "setState",
                    "failed",
                    &format!(
                        "This issue's workflow has no move to \"{wanted_state}\" from \"{current_status}\"."
                    ),
                )
            })?;
            let transition_id = wanted["id"].as_str().ok_or_else(|| {
                fail(
                    op,
                    "setState",
                    "failed",
                    "Jira returned an unexpected body.",
                )
            })?;
            api.transition(&key, transition_id).await?;
            Ok(Value::Null)
        }
        _ => Err(unsupported()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::issues::trackers::{dispatch_with_jira_enabled, ENABLE_JIRA_TRACKER};
    use crate::provider_rpc;
    use axum::{
        body::Bytes,
        extract::{Request, State},
        http::StatusCode,
        response::{IntoResponse, Response},
        Router,
    };
    use base64::Engine as _;
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;

    #[derive(Clone, Debug)]
    struct RecordedRequest {
        method: String,
        path: String,
        query: String,
        auth: Option<String>,
        body: Option<Value>,
    }

    type Handler = Arc<
        dyn Fn(
                &RecordedRequest,
            ) -> (
                StatusCode,
                Option<(&'static str, &'static str)>,
                Option<Value>,
            ) + Send
            + Sync,
    >;

    struct MockServer {
        origin: String,
        requests: Arc<Mutex<Vec<RecordedRequest>>>,
        handle: tokio::task::JoinHandle<()>,
    }

    impl Drop for MockServer {
        fn drop(&mut self) {
            self.handle.abort();
        }
    }

    async fn start_mock_jira(handler: Handler) -> MockServer {
        let requests = Arc::new(Mutex::new(Vec::<RecordedRequest>::new()));
        let reqs_clone = requests.clone();
        let app = Router::new()
            .fallback(
                move |State((h, log)): State<(Handler, Arc<Mutex<Vec<RecordedRequest>>>)>,
                      req: Request| async move {
                    let method = req.method().as_str().to_owned();
                    let path = req.uri().path().to_owned();
                    let query = req.uri().query().unwrap_or("").to_owned();
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    let bytes: Bytes = axum::body::to_bytes(req.into_body(), 1024 * 1024)
                        .await
                        .unwrap_or_default();
                    let body = if bytes.is_empty() {
                        None
                    } else {
                        serde_json::from_slice::<Value>(&bytes).ok()
                    };
                    let rec = RecordedRequest {
                        method,
                        path,
                        query,
                        auth,
                        body,
                    };
                    let (status, extra_header, response_body) = h(&rec);
                    log.lock().unwrap().push(rec);
                    let mut resp: Response = match response_body {
                        Some(json_val) => (status, axum::Json(json_val)).into_response(),
                        None => status.into_response(),
                    };
                    if let Some((k, v)) = extra_header {
                        resp.headers_mut().insert(k, v.parse().unwrap());
                    }
                    resp
                },
            )
            .with_state((handler, reqs_clone));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        MockServer {
            origin: format!("http://127.0.0.1:{port}"),
            requests,
            handle,
        }
    }

    async fn test_state(origin: &str) -> (tempfile::TempDir, Arc<AppState>, String) {
        let dir = tempfile::tempdir().unwrap();
        let project_dir = dir.path().join("proj");
        std::fs::create_dir_all(&project_dir).unwrap();
        let state = AppState::new(dir.path(), vec![]).await.unwrap();
        state.issues.lock().await.jira_transport_origin = Some(origin.to_owned());
        let project_id = "proj-1".to_owned();
        state.store.write().await.projects.insert(
            project_id.clone(),
            Project {
                id: project_id.clone(),
                name: "Web".to_owned(),
                path: project_dir.to_string_lossy().into_owned(),
                created_at: 1,
            },
        );
        (dir, state, project_id)
    }

    fn julius() -> Value {
        json!({
            "accountId": "acc_julius",
            "displayName": "Julius",
            "emailAddress": "julius@acme.test",
            "avatarUrls": {"48x48": "https://avatars.test/acc_julius"},
        })
    }

    fn theo() -> Value {
        json!({
            "accountId": "acc_theo",
            "displayName": "Theo",
            "emailAddress": "theo@acme.test",
            "avatarUrls": {"48x48": "https://avatars.test/acc_theo"},
        })
    }

    fn make_issue(
        key: &str,
        status_name: &str,
        category: &str,
        extra_fields: Value,
        extra: Value,
    ) -> Value {
        let project_key = key.split('-').next().unwrap_or("ENG");
        let mut fields = json!({
            "summary": format!("Issue {key}"),
            "status": {"name": status_name, "statusCategory": {"key": category}},
            "project": {"key": project_key},
            "reporter": julius(),
            "assignee": theo(),
            "labels": ["bug"],
            "created": "2026-07-01T10:00:00.000+0200",
            "updated": "2026-07-02T10:00:00.000+0000",
            "resolutiondate": null,
        });
        if let (Some(dest), Some(src)) = (fields.as_object_mut(), extra_fields.as_object()) {
            for (k, v) in src {
                dest.insert(k.clone(), v.clone());
            }
        }
        let mut out = json!({
            "id": format!("id_{key}"),
            "key": key,
            "fields": fields,
        });
        if let (Some(dest), Some(src)) = (out.as_object_mut(), extra.as_object()) {
            for (k, v) in src {
                dest.insert(k.clone(), v.clone());
            }
        }
        out
    }

    #[test]
    fn site_origin_and_url_and_key_parsing() {
        assert_eq!(
            api::site_origin("acme").as_deref(),
            Some("https://acme.atlassian.net")
        );
        assert_eq!(
            api::site_origin("acme.atlassian.net").as_deref(),
            Some("https://acme.atlassian.net")
        );
        assert_eq!(
            api::site_origin("https://other.atlassian.net/jira/software").as_deref(),
            Some("https://other.atlassian.net")
        );
        assert_eq!(api::site_origin("http://plain.test"), None);
        assert_eq!(api::site_origin("https://localhost"), None);
        assert_eq!(
            api::site_origin("localhost").as_deref(),
            Some("https://localhost.atlassian.net")
        );
        assert_eq!(api::site_origin("   "), None);

        let url = url::Url::parse("https://Acme.Atlassian.net/browse/ENG_2-42").unwrap();
        assert_eq!(
            parse_jira_issue_url(&url),
            Some(JiraIssueLink {
                host: "atlassian.net",
                workspace: "acme.atlassian.net".to_owned(),
                scope: "ENG_2".to_owned(),
                key: "ENG_2-42".to_owned(),
            })
        );
        assert_eq!(
            parse_jira_issue_url(
                &url::Url::parse("http://acme.atlassian.net/browse/ENG-1").unwrap()
            ),
            None
        );
        assert_eq!(
            parse_jira_issue_url(&url::Url::parse("https://atlassian.net/browse/ENG-1").unwrap()),
            None
        );
        assert_eq!(
            parse_jira_issue_url(
                &url::Url::parse("https://acme.atlassian.net/browse/ENG-0").unwrap()
            ),
            None
        );
        assert_eq!(
            parse_jira_issue_url(
                &url::Url::parse("https://acme.atlassian.net/projects/ENG-1").unwrap()
            ),
            None
        );

        assert_eq!(
            require_key("detail", "getIssue", " eng-7 ").unwrap(),
            "ENG-7"
        );
        assert!(require_key("detail", "getIssue", "ENG-0").is_err());
        assert!(require_key("detail", "getIssue", "bad").is_err());

        assert_eq!(
            iso("2026-07-01T10:00:00.000+0200"),
            "2026-07-01T08:00:00.000Z"
        );
        assert_eq!(
            iso("2026-07-02T10:00:00.000+0000"),
            "2026-07-02T10:00:00.000Z"
        );
    }

    #[tokio::test]
    async fn tracker_registration_connect_fields_accounts_and_bindings() {
        let mock = start_mock_jira(Arc::new(|req| {
            match (req.method.as_str(), req.path.as_str()) {
                ("GET", "/rest/api/3/myself") => {
                    if req.auth.as_deref()
                        == Some(&format!(
                            "Basic {}",
                            base64::engine::general_purpose::STANDARD.encode("j@acme.test:bad_tok")
                        ))
                    {
                        (
                            StatusCode::UNAUTHORIZED,
                            None,
                            Some(json!({"message": "Unauthorized"})),
                        )
                    } else {
                        (StatusCode::OK, None, Some(julius()))
                    }
                }
                ("GET", "/rest/api/3/project/search") => (
                    StatusCode::OK,
                    None,
                    Some(json!({"values": [{"key": "ENG", "name": "Engineering"}]})),
                ),
                _ => (
                    StatusCode::NOT_FOUND,
                    None,
                    Some(json!({"errorMessages": ["missing"]})),
                ),
            }
        }))
        .await;

        let (_dir, state, proj_id) = test_state(&mock.origin).await;

        // v0.1.15: default `issueTrackers.list` includes both Linear and Jira.
        const { assert!(ENABLE_JIRA_TRACKER) };
        let default_list = provider_rpc::dispatch(&state, "issueTrackers.list", &json!({}))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(default_list["trackers"].as_array().unwrap().len(), 2);
        assert_eq!(default_list["trackers"][0]["tracker"], "linear");
        assert_eq!(default_list["trackers"][1]["tracker"], "jira");

        // With Jira enabled: both Linear and Jira appear, in order, with Jira credential fields.
        let full_list = dispatch_with_jira_enabled(&state, "issueTrackers.list", &json!({}))
            .await
            .unwrap()
            .unwrap();
        let trackers = full_list["trackers"].as_array().unwrap();
        assert_eq!(trackers.len(), 2);
        assert_eq!(trackers[0]["tracker"], "linear");
        assert_eq!(trackers[1]["tracker"], "jira");
        assert_eq!(trackers[1]["host"], "atlassian.net");
        assert_eq!(trackers[1]["scopeNoun"], "project");
        assert_eq!(trackers[1]["connected"], false);
        assert!(trackers[1].get("fields").is_none());
        assert_eq!(
            trackers[1]["credential"]["fields"],
            json!([
                {"key": "site", "label": "Site", "placeholder": "yourteam.atlassian.net"},
                {"key": "email", "label": "Account email", "placeholder": "you@example.com"},
            ])
        );

        // Missing required fields rejected before hitting Jira.
        let missing_site = provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({"tracker": "jira", "token": "tok_new", "fields": {"email": "j@acme.test"}}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(missing_site["reason"], "rejected");
        assert_eq!(missing_site["detail"], "Jira needs its site too.");

        let missing_email = provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({"tracker": "jira", "token": "tok_new", "fields": {"site": "acme"}}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(missing_email["reason"], "rejected");
        assert_eq!(missing_email["detail"], "Jira needs its account email too.");

        // Non-https site rejected.
        let http_site = provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({"tracker": "jira", "token": "tok_new", "fields": {"site": "http://plain.test", "email": "j@acme.test"}}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(http_site["reason"], "rejected");
        assert_eq!(
            http_site["detail"],
            "Enter the Jira site as yourteam.atlassian.net."
        );

        // 401 from Jira rejected.
        let bad_auth = provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({"tracker": "jira", "token": "bad_tok", "fields": {"site": "acme", "email": "j@acme.test"}}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(bad_auth["reason"], "rejected");
        assert_eq!(bad_auth["detail"], "Jira rejected the email or API token.");

        // Valid connect vets credential and stores fields.
        let connected = provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({
                "tracker": "jira",
                "token": "tok_new",
                "fields": {"site": "https://other.atlassian.net/jira/software", "email": "j@acme.test"}
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(connected["connected"], true);
        assert_eq!(connected["account"], "Julius");
        assert_eq!(connected["workspace"], "other.atlassian.net");
        assert_eq!(
            connected["scopes"],
            json!([{"key": "ENG", "name": "Engineering"}])
        );
        assert_eq!(
            connected["fields"],
            json!({"site": "https://other.atlassian.net/jira/software", "email": "j@acme.test"})
        );
        let expected_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("j@acme.test:tok_new")
        );
        assert_eq!(
            mock.requests
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .auth
                .as_deref(),
            Some(expected_auth.as_str())
        );

        // Duplicate credential as second account rejected.
        let dup = provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({
                "tracker": "jira",
                "token": "tok_new",
                "addAccount": true,
                "fields": {"site": "https://other.atlassian.net/jira/software", "email": "j@acme.test"}
            }),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            dup["detail"],
            "This credential is already connected as another account."
        );

        // Empty additionalScopes is omitted from the stored binding; invalid entries are rejected.
        provider_rpc::dispatch(
            &state,
            "issueTrackers.bindProject",
            &json!({
                "projectId": proj_id,
                "binding": {"tracker": "jira", "scope": "ENG", "additionalScopes": []}
            }),
        )
        .await
        .unwrap()
        .unwrap();
        let listed_empty = dispatch_with_jira_enabled(&state, "issueTrackers.list", &json!({}))
            .await
            .unwrap()
            .unwrap();
        assert!(listed_empty["bindings"][&proj_id]
            .get("additionalScopes")
            .is_none());

        let blank_extra = provider_rpc::dispatch(
            &state,
            "issueTrackers.bindProject",
            &json!({
                "projectId": proj_id,
                "binding": {"tracker": "jira", "scope": "ENG", "additionalScopes": ["  "]}
            }),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(blank_extra["reason"], "failed");

        let too_many: Vec<String> = (0..251).map(|i| format!("S{i}")).collect();
        let over_limit = provider_rpc::dispatch(
            &state,
            "issueTrackers.bindProject",
            &json!({
                "projectId": proj_id,
                "binding": {"tracker": "jira", "scope": "ENG", "additionalScopes": too_many}
            }),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(over_limit["reason"], "failed");

        // Bind project with additionalScopes, verify projectScopes & list.
        provider_rpc::dispatch(
            &state,
            "issueTrackers.bindProject",
            &json!({
                "projectId": proj_id,
                "binding": {"tracker": "jira", "scope": "ENG", "additionalScopes": ["OPS"]}
            }),
        )
        .await
        .unwrap()
        .unwrap();
        let scopes = crate::issues::project_scopes(&state).await.unwrap();
        assert_eq!(
            scopes,
            json!([
                {"projectId": proj_id, "tracker": "jira", "host": "atlassian.net", "scope": "ENG"},
                {"projectId": proj_id, "tracker": "jira", "host": "atlassian.net", "scope": "OPS"},
            ])
        );

        // Disconnect clears Jira credential and Jira binding.
        let disconnected = provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({"tracker": "jira", "token": null}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(disconnected["connected"], false);
        assert!(disconnected.get("fields").is_none());
        let after = dispatch_with_jira_enabled(&state, "issueTrackers.list", &json!({}))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after["bindings"], json!({}));
    }

    async fn setup_bound_jira() -> (MockServer, tempfile::TempDir, Arc<AppState>, String) {
        let mock = start_mock_jira(Arc::new(|req| match (req.method.as_str(), req.path.as_str()) {
            ("GET", "/rest/api/3/myself") => (StatusCode::OK, None, Some(julius())),
            ("GET", "/rest/api/3/project/search") => (
                StatusCode::OK,
                None,
                Some(json!({"values": [{"key": "ENG", "name": "Engineering"}, {"key": "HELP", "name": "Support"}]})),
            ),
            ("GET", "/rest/api/3/user/search") => (
                StatusCode::OK,
                None,
                Some(json!([
                    {"accountId": "acc_other", "displayName": "Theodore", "emailAddress": "theodore@acme.test"},
                    theo(),
                ])),
            ),
            ("POST", "/rest/api/3/search/jql") => {
                let jql = req.body.as_ref().and_then(|b| b["jql"].as_str()).unwrap_or("");
                if jql.contains("key = \"ENG-999\"") {
                    return (
                        StatusCode::BAD_REQUEST,
                        None,
                        Some(json!({"errorMessages": ["An issue with key 'ENG-999' does not exist"]})),
                    );
                }
                (
                    StatusCode::OK,
                    None,
                    Some(json!({
                        "issues": [make_issue(
                            "ENG-2",
                            "Done",
                            "done",
                            json!({"resolutiondate": "2026-07-03T00:00:00.000+0000"}),
                            json!({}),
                        )],
                        "nextPageToken": "page3",
                    })),
                )
            }
            ("GET", "/rest/api/3/issue/ENG-7") => {
                if req.query == "fields=project" {
                    return (
                        StatusCode::OK,
                        None,
                        Some(json!({"fields": {"project": {"key": "ENG", "projectTypeKey": "software"}}})),
                    );
                }
                (
                    StatusCode::OK,
                    None,
                    Some(make_issue(
                        "ENG-7",
                        "In Progress",
                        "indeterminate",
                        json!({
                            "description": {
                                "type": "doc",
                                "content": [{"type": "paragraph", "content": [{"type": "text", "text": "Body"}]}],
                            },
                        }),
                        json!({
                            "transitions": [
                                {"id": "31", "name": "Finish", "to": {"name": "Done", "statusCategory": {"key": "done"}}},
                                {"id": "41", "name": "Cancel", "to": {"name": "Done", "statusCategory": {"key": "done"}}},
                                {"id": "11", "name": "Back", "to": {"name": "To Do", "statusCategory": {"key": "new"}}},
                            ],
                            "changelog": {
                                "histories": [{
                                    "id": "h1",
                                    "author": theo(),
                                    "created": "2026-07-02T09:00:00.000+0000",
                                    "items": [
                                        {"field": "status", "fromString": "Done", "toString": "In Progress"},
                                        {"field": "resolution", "fromString": "Done", "toString": null},
                                        {"field": "labels", "fromString": "old bug", "toString": "bug new"},
                                        {"field": "assignee", "fromString": "Julius", "toString": "Theo"},
                                        {"field": "summary", "fromString": "Was", "toString": "Issue ENG-7"},
                                        {"field": "Rank", "fromString": "", "toString": "Ranked higher"},
                                    ],
                                }],
                            },
                        }),
                    )),
                )
            }
            ("GET", "/rest/api/3/issue/ENG-8") => (
                StatusCode::OK,
                None,
                Some(make_issue(
                    "ENG-8",
                    "In Progress",
                    "indeterminate",
                    json!({
                        "description": {
                            "type": "doc",
                            "content": [{"type": "mediaSingle", "content": []}],
                        },
                    }),
                    json!({}),
                )),
            ),
            ("GET", "/rest/api/3/issue/ENG-404") => (
                StatusCode::NOT_FOUND,
                None,
                Some(json!({"errorMessages": ["Issue does not exist"]})),
            ),
            ("GET", "/rest/api/3/issue/ENG-429") => (
                StatusCode::TOO_MANY_REQUESTS,
                Some(("retry-after", "30")),
                Some(json!({"message": "Too many requests"})),
            ),
            ("GET", "/rest/api/3/issue/ENG-403") => (
                StatusCode::FORBIDDEN,
                None,
                Some(json!({})),
            ),
            ("GET", "/rest/api/3/issue/ENG-500") => (
                StatusCode::OK,
                None,
                Some(json!({"key": "ENG-500"})),
            ),
            ("GET", "/rest/api/3/issue/HELP-3") => (
                StatusCode::OK,
                None,
                Some(make_issue(
                    "HELP-3",
                    "In Progress",
                    "indeterminate",
                    json!({"project": {"key": "HELP", "projectTypeKey": "service_desk"}}),
                    json!({}),
                )),
            ),
            ("GET", "/rest/api/3/issue/ENG-7/comment") => {
                if req.query.contains("startAt=1") {
                    (
                        StatusCode::OK,
                        None,
                        Some(json!({
                            "total": 2,
                            "comments": [{
                                "id": "c8",
                                "author": julius(),
                                "created": "2026-07-02T10:00:00.000+0000",
                                "body": {"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": "Older"}]}]},
                            }],
                        })),
                    )
                } else {
                    (
                        StatusCode::OK,
                        None,
                        Some(json!({
                            "total": 51,
                            "comments": [{
                                "id": "c9",
                                "author": theo(),
                                "created": "2026-07-02T11:00:00.000+0000",
                                "body": {"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": "Hi"}]}]},
                            }],
                        })),
                    )
                }
            }
            ("GET", "/rest/api/3/issue/HELP-3/comment") => (
                StatusCode::OK,
                None,
                Some(json!({
                    "total": 1,
                    "comments": [{
                        "id": "c1",
                        "author": theo(),
                        "created": "2026-07-02T11:00:00.000+0000",
                        "jsdPublic": false,
                        "body": {"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": "Secret"}]}]},
                    }],
                })),
            ),
            ("GET", "/rest/api/3/mypermissions") => (
                StatusCode::OK,
                None,
                Some(json!({
                    "permissions": {
                        "TRANSITION_ISSUES": {"havePermission": true},
                        "ADD_COMMENTS": {"havePermission": true},
                        "EDIT_ISSUES": {"havePermission": false},
                        "ASSIGN_ISSUES": {"havePermission": true},
                    }
                })),
            ),
            ("GET", "/rest/api/3/label") => (
                StatusCode::OK,
                None,
                Some(json!({"values": ["bug", "urgent"]})),
            ),
            ("GET", "/rest/api/3/user/assignable/search") => {
                if req.query.contains("startAt=0") {
                    (StatusCode::OK, None, Some(json!([julius(), theo()])))
                } else {
                    (StatusCode::OK, None, Some(json!([])))
                }
            }
            ("GET", "/rest/api/3/issue/createmeta/ENG/issuetypes") => (
                StatusCode::OK,
                None,
                Some(json!({
                    "issueTypes": [
                        {"id": "5", "name": "Sub-task", "subtask": true},
                        {"id": "1", "name": "Bug"},
                        {"id": "3", "name": "Task"},
                    ]
                })),
            ),
            ("POST", "/rest/api/3/issue") => (StatusCode::CREATED, None, Some(json!({"id": "1", "key": "ENG-9"}))),
            ("PUT", "/rest/api/3/issue/ENG-8") => (StatusCode::NO_CONTENT, None, None),
            ("POST", "/rest/api/3/issue/ENG-7/transitions") => (StatusCode::NO_CONTENT, None, None),
            ("POST", "/rest/api/3/issue/ENG-7/comment") => (StatusCode::CREATED, None, Some(json!({}))),
            ("POST", "/rest/api/3/issue/HELP-3/comment") => (StatusCode::CREATED, None, Some(json!({}))),
            _ => (StatusCode::NOT_FOUND, None, Some(json!({"errorMessages": [format!("unhandled {}", req.path)]}))),
        }))
        .await;

        let (dir, state, proj_id) = test_state(&mock.origin).await;
        provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({
                "tracker": "jira",
                "token": "tok_stored",
                "fields": {"site": "acme", "email": "julius@acme.test"}
            }),
        )
        .await
        .unwrap()
        .unwrap();
        provider_rpc::dispatch(
            &state,
            "issueTrackers.bindProject",
            &json!({
                "projectId": proj_id,
                "binding": {"tracker": "jira", "scope": "ENG", "additionalScopes": ["HELP"]}
            }),
        )
        .await
        .unwrap()
        .unwrap();
        (mock, dir, state, proj_id)
    }

    #[tokio::test]
    async fn jira_list_filters_and_reference_fallback() {
        let (mock, _dir, state, proj_id) = setup_bound_jira().await;

        let listed = provider_rpc::dispatch(
            &state,
            "issues.list",
            &json!({
                "projectId": proj_id,
                "state": "open",
                "involvement": "assigned",
                "assignee": "Theo",
                "labels": ["bug"],
                "query": "12",
                "sort": "created",
                "limit": 30,
                "cursors": {"atlassian.net eng": "page2"}
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(listed["viewers"]["atlassian.net"], "Julius");
        assert_eq!(listed["nextCursors"]["atlassian.net eng"], "page3");
        assert_eq!(listed["entries"].as_array().unwrap().len(), 1);
        assert_eq!(listed["entries"][0]["key"], "ENG-2");
        assert_eq!(
            listed["entries"][0]["url"],
            "https://acme.atlassian.net/browse/ENG-2"
        );
        assert_eq!(
            listed["entries"][0]["createdAt"],
            "2026-07-01T08:00:00.000Z"
        );
        assert_eq!(listed["entries"][0]["closedAt"], "2026-07-03T00:00:00.000Z");
        assert_eq!(listed["trackers"][0]["tracker"], "jira");
        assert_eq!(
            listed["trackers"][0]["capabilities"]["internalComments"],
            true
        );
        let search_req = mock
            .requests
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|r| r.path == "/rest/api/3/search/jql")
            .cloned()
            .unwrap();
        assert_eq!(
            search_req.body.unwrap()["jql"],
            "project = \"ENG\" AND statusCategory != Done AND assignee = currentUser() AND assignee = \"acc_theo\" AND labels = \"bug\" AND (text ~ \"12\" OR key = \"ENG-12\") ORDER BY created DESC"
        );

        let fallback = provider_rpc::dispatch(
            &state,
            "issues.list",
            &json!({"projectId": proj_id, "state": "open", "query": "999", "cursors": {"atlassian.net eng": "p1"}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(fallback["entries"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn jira_detail_comments_and_candidates() {
        let (_mock, _dir, state, proj_id) = setup_bound_jira().await;

        let detail = provider_rpc::dispatch(
            &state,
            "issues.detail",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "eng-7"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(detail["key"], "ENG-7");
        assert_eq!(detail["body"], "Body");
        assert_eq!(detail["viewer"], "Julius");
        assert_eq!(detail["commentCount"], 51);
        assert_eq!(detail["commentsCursor"], "1");
        assert_eq!(detail["writable"], true);
        assert_eq!(
            detail["states"],
            json!([
                {"category": "open", "name": "To Do"},
                {"category": "open", "name": "In Progress"},
                {"category": "closed", "name": "Done"},
            ])
        );
        assert_eq!(
            detail["viewerPermissions"],
            json!({"setState": true, "comment": true, "edit": false, "labels": false, "assignees": true})
        );
        let event_pairs: Vec<(String, String)> = detail["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                (
                    e["kind"].as_str().unwrap().to_owned(),
                    e["detail"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        assert_eq!(
            event_pairs,
            vec![
                ("reopened".into(), "In Progress".into()),
                ("labeled".into(), "new".into()),
                ("unlabeled".into(), "old".into()),
                ("unassigned".into(), "Julius".into()),
                ("assigned".into(), "Theo".into()),
                ("renamed".into(), "Issue ENG-7".into()),
            ]
        );

        let help_detail = provider_rpc::dispatch(
            &state,
            "issues.detail",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "HELP", "key": "HELP-3"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(help_detail["commentAudiences"], true);
        assert_eq!(help_detail["comments"][0]["internal"], true);

        let comments_page = provider_rpc::dispatch(
            &state,
            "issues.comments",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-7", "cursor": "1"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(comments_page["comments"][0]["id"], "c8");
        assert_eq!(comments_page["nextCursor"], Value::Null);

        let candidates = provider_rpc::dispatch(
            &state,
            "issues.candidates",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(candidates["assigneeSearch"], true);
        assert_eq!(candidates["labels"].as_array().unwrap().len(), 2);
        assert_eq!(candidates["assignees"][1]["id"], "acc_theo");

        let queried = provider_rpc::dispatch(
            &state,
            "issues.candidates",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "query": "theo"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(queried["labels"], json!([]));
    }

    #[tokio::test]
    async fn jira_create_update_and_comment_audiences() {
        let (mock, _dir, state, proj_id) = setup_bound_jira().await;

        let created = provider_rpc::dispatch(
            &state,
            "issues.create",
            &json!({
                "projectId": proj_id,
                "tracker": "jira",
                "scope": "ENG",
                "title": "New",
                "body": "Hello",
                "labels": ["bug"],
                "assignees": ["theo@acme.test"]
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            created,
            json!({"key": "ENG-9", "displayKey": "ENG-9", "url": "https://acme.atlassian.net/browse/ENG-9"})
        );
        let create_req = mock.requests.lock().unwrap().last().cloned().unwrap();
        assert_eq!(
            create_req.body.unwrap(),
            json!({
                "fields": {
                    "project": {"key": "ENG"},
                    "issuetype": {"id": "3"},
                    "summary": "New",
                    "description": {
                        "version": 1,
                        "type": "doc",
                        "content": [{"type": "paragraph", "content": [{"type": "text", "text": "Hello"}]}],
                    },
                    "labels": ["bug"],
                    "assignee": {"accountId": "acc_theo"},
                }
            })
        );

        let software_internal = provider_rpc::dispatch(
            &state,
            "issues.comment",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-7", "body": "Hi", "audience": "internal"}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(software_internal["detail"]
            .as_str()
            .unwrap()
            .contains("not in a Service Management project"));

        provider_rpc::dispatch(
            &state,
            "issues.comment",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "HELP", "key": "HELP-3", "body": "Looking"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            mock.requests
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .body
                .as_ref()
                .unwrap()["properties"],
            json!([{"key": "sd.public.comment", "value": {"internal": true}}])
        );

        provider_rpc::dispatch(
            &state,
            "issues.comment",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "HELP", "key": "HELP-3", "body": "Fixed", "audience": "public"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            mock.requests
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .body
                .as_ref()
                .unwrap()["properties"],
            json!([{"key": "sd.public.comment", "value": {"internal": false}}])
        );

        let unwritable = provider_rpc::dispatch(
            &state,
            "issues.update",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-8", "body": "new"}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(unwritable["detail"]
            .as_str()
            .unwrap()
            .contains("Edit it in Jira"));

        provider_rpc::dispatch(
            &state,
            "issues.update",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-8", "title": "Renamed", "assignees": []}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            mock.requests.lock().unwrap().last().unwrap().body,
            Some(json!({"fields": {"summary": "Renamed", "assignee": null}}))
        );

        // Explicit JSON null fields are treated as absent: all-null returns "Nothing to change.",
        // and null body alongside a title skips the unwritable-description fetch.
        let null_only = provider_rpc::dispatch(
            &state,
            "issues.update",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-8", "title": null}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(null_only["detail"], "Nothing to change.");

        let reqs_before = mock.requests.lock().unwrap().len();
        provider_rpc::dispatch(
            &state,
            "issues.update",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-8", "body": null, "title": "Renamed Again"}),
        )
        .await
        .unwrap()
        .unwrap();
        let new_reqs: Vec<String> = mock.requests.lock().unwrap()[reqs_before..]
            .iter()
            .map(|r| format!("{} {}", r.method, r.path))
            .collect();
        assert_eq!(new_reqs, vec!["PUT /rest/api/3/issue/ENG-8"]);

        // Malformed issue payload in add_comment (missing fields object) fails rather than
        // silently defaulting service_desk to false.
        let malformed_comment = provider_rpc::dispatch(
            &state,
            "issues.comment",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-500", "body": "Hi"}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            malformed_comment["detail"],
            "Jira returned an unexpected body."
        );
    }

    #[tokio::test]
    async fn jira_set_state_and_error_cases() {
        let (mock, _dir, state, proj_id) = setup_bound_jira().await;

        let ambiguous = provider_rpc::dispatch(
            &state,
            "issues.setState",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-7", "state": "Done"}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(ambiguous["detail"]
            .as_str()
            .unwrap()
            .contains("\"Finish\", \"Cancel\""));

        provider_rpc::dispatch(
            &state,
            "issues.setState",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-7", "state": "Finish"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            mock.requests.lock().unwrap().last().unwrap().body,
            Some(json!({"transition": {"id": "31"}}))
        );

        let missing_move = provider_rpc::dispatch(
            &state,
            "issues.setState",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-7", "state": "Blocked"}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            missing_move["detail"],
            "This issue's workflow has no move to \"Blocked\" from \"In Progress\"."
        );

        let before = mock.requests.lock().unwrap().len();
        let foreign = provider_rpc::dispatch(
            &state,
            "issues.setState",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "OPS-1", "state": "Done"}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            foreign["detail"],
            "OPS-1 does not belong to Jira project ENG."
        );
        assert_eq!(mock.requests.lock().unwrap().len(), before);

        let no_templates = provider_rpc::dispatch(
            &state,
            "issues.templates",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG"}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            no_templates["detail"],
            "This tracker does not support issue templates."
        );

        let no_react = provider_rpc::dispatch(
            &state,
            "issues.react",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-7", "content": "heart", "reacted": true}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            no_react["detail"],
            "This tracker does not support reactions."
        );

        let read_only = provider_rpc::dispatch(
            &state,
            "issues.comment",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "OTHER", "key": "OTHER-1", "body": "no"}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(read_only["reason"], "read-only");

        let bad_label = provider_rpc::dispatch(
            &state,
            "issues.create",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "title": "T", "body": "", "labels": ["has space"], "assignees": []}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            bad_label["detail"],
            "A Jira label has no spaces: \"has space\"."
        );

        let e404 = provider_rpc::dispatch(
            &state,
            "issues.detail",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-404"}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(e404["reason"], "not-found");
        assert_eq!(e404["detail"], "Issue does not exist");

        let e429 = provider_rpc::dispatch(
            &state,
            "issues.detail",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-429"}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(e429["reason"], "rate-limited");
        assert!(e429["retryAt"].as_u64().is_some());

        let e403 = provider_rpc::dispatch(
            &state,
            "issues.detail",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-403"}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            e403["detail"],
            "This Jira account is not allowed to do that."
        );
    }

    #[tokio::test]
    async fn connect_trims_token_and_fields_and_rejects_blank_fields() {
        let mock = start_mock_jira(Arc::new(|req| {
            match (req.method.as_str(), req.path.as_str()) {
                ("GET", "/rest/api/3/myself") => (StatusCode::OK, None, Some(julius())),
                ("GET", "/rest/api/3/project/search") => (
                    StatusCode::OK,
                    None,
                    Some(json!({"values": [{"key": "ENG", "name": "Engineering"}]})),
                ),
                _ => (StatusCode::NOT_FOUND, None, Some(json!({}))),
            }
        }))
        .await;
        let (_dir, state, _proj_id) = test_state(&mock.origin).await;

        let blank_site = provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({"tracker": "jira", "token": "tok", "fields": {"site": "   ", "email": "j@acme.test"}}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(blank_site["reason"], "rejected");
        assert_eq!(blank_site["detail"], "Jira needs its site too.");

        let blank_email = provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({"tracker": "jira", "token": "tok", "fields": {"site": "acme", "email": ""}}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(blank_email["reason"], "rejected");
        assert_eq!(blank_email["detail"], "Jira needs its account email too.");

        let connected = provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({
                "tracker": "jira",
                "token": "  tok_trim\n",
                "fields": {"site": " acme ", "email": " j@acme.test "}
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            connected["fields"],
            json!({"site": "acme", "email": "j@acme.test"})
        );
        let expected_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("j@acme.test:tok_trim")
        );
        assert_eq!(
            mock.requests
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .auth
                .as_deref(),
            Some(expected_auth.as_str())
        );

        // Unpadded duplicate is caught by heldElsewhere because trimmed credentials match.
        let dup = provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({
                "tracker": "jira",
                "token": "tok_trim",
                "addAccount": true,
                "fields": {"site": "acme", "email": "j@acme.test"}
            }),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            dup["detail"],
            "This credential is already connected as another account."
        );
    }

    #[tokio::test]
    async fn page_skips_blank_filters_and_resolve_account_id_validates_unicode_and_missing_id() {
        let mock = start_mock_jira(Arc::new(|req| match (req.method.as_str(), req.path.as_str()) {
            ("GET", "/rest/api/3/myself") => (StatusCode::OK, None, Some(julius())),
            ("GET", "/rest/api/3/project/search") => (
                StatusCode::OK,
                None,
                Some(json!({"values": [{"key": "ENG", "name": "Engineering"}]})),
            ),
            ("POST", "/rest/api/3/search/jql") => {
                (StatusCode::OK, None, Some(json!({"issues": []})))
            }
            ("GET", "/rest/api/3/user/assignable/search") => {
                if req.query.contains("startAt=0") {
                    (
                        StatusCode::OK,
                        None,
                        Some(json!([
                            {"accountId": "acc_renee", "displayName": "Renée", "emailAddress": "renee@acme.test"},
                            {"displayName": "Ghost", "emailAddress": "ghost@acme.test"},
                        ])),
                    )
                } else {
                    (StatusCode::OK, None, Some(json!([])))
                }
            }
            ("PUT", "/rest/api/3/issue/ENG-8") => (StatusCode::NO_CONTENT, None, None),
            _ => (StatusCode::NOT_FOUND, None, Some(json!({}))),
        }))
        .await;
        let (_dir, state, proj_id) = test_state(&mock.origin).await;
        provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({
                "tracker": "jira",
                "token": "tok",
                "fields": {"site": "acme", "email": "j@acme.test"}
            }),
        )
        .await
        .unwrap()
        .unwrap();
        provider_rpc::dispatch(
            &state,
            "issueTrackers.bindProject",
            &json!({"projectId": proj_id, "binding": {"tracker": "jira", "scope": "ENG"}}),
        )
        .await
        .unwrap()
        .unwrap();

        // Whitespace-only query/assignee and blank labels are skipped instead of emitting invalid JQL.
        let reqs_before = mock.requests.lock().unwrap().len();
        provider_rpc::dispatch(
            &state,
            "issues.list",
            &json!({
                "projectId": proj_id,
                "state": "open",
                "assignee": "   ",
                "query": "   ",
                "labels": ["", "  ", " bug "],
            }),
        )
        .await
        .unwrap()
        .unwrap();
        let new_reqs: Vec<RecordedRequest> = mock.requests.lock().unwrap()[reqs_before..].to_vec();
        assert!(new_reqs.iter().all(|r| r.path != "/rest/api/3/user/search"));
        let search = new_reqs
            .iter()
            .find(|r| r.path == "/rest/api/3/search/jql")
            .unwrap();
        assert_eq!(
            search.body.as_ref().unwrap()["jql"],
            "project = \"ENG\" AND statusCategory != Done AND labels = \"bug\" ORDER BY updated DESC"
        );

        // Unicode displayName matching works case-insensitively.
        assert!(same_text(Some("Renée"), "renée"));
        provider_rpc::dispatch(
            &state,
            "issues.update",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-8", "assignees": ["renée"]}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            mock.requests.lock().unwrap().last().unwrap().body,
            Some(json!({"fields": {"assignee": {"accountId": "acc_renee"}}}))
        );

        // Matched user missing accountId fails instead of silently unassigning the issue.
        let bad_user = provider_rpc::dispatch(
            &state,
            "issues.update",
            &json!({"projectId": proj_id, "tracker": "jira", "scope": "ENG", "key": "ENG-8", "assignees": ["Ghost"]}),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(bad_user["detail"], "Jira returned an unexpected body.");
    }

    #[tokio::test]
    async fn list_error_includes_scope_suffix_when_project_also_has_github_remote() {
        let mock = start_mock_jira(Arc::new(|req| {
            match (req.method.as_str(), req.path.as_str()) {
                ("GET", "/rest/api/3/myself") => (StatusCode::OK, None, Some(julius())),
                ("GET", "/rest/api/3/project/search") => (
                    StatusCode::OK,
                    None,
                    Some(json!({"values": [{"key": "ENG", "name": "Engineering"}]})),
                ),
                ("POST", "/rest/api/3/search/jql") => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    None,
                    Some(json!({"errorMessages": ["Jira boom"]})),
                ),
                _ => (StatusCode::NOT_FOUND, None, Some(json!({}))),
            }
        }))
        .await;
        let (_dir, state, proj_id) = test_state(&mock.origin).await;
        let proj_path = state.store.read().await.projects[&proj_id].path.clone();
        assert!(std::process::Command::new("git")
            .args(["-C", &proj_path, "init", "-q"])
            .status()
            .unwrap()
            .success());
        assert!(std::process::Command::new("git")
            .args([
                "-C",
                &proj_path,
                "remote",
                "add",
                "origin",
                "https://github.com/acme/web.git"
            ])
            .status()
            .unwrap()
            .success());

        provider_rpc::dispatch(
            &state,
            "issueTrackers.connect",
            &json!({
                "tracker": "jira",
                "token": "tok",
                "fields": {"site": "acme", "email": "j@acme.test"}
            }),
        )
        .await
        .unwrap()
        .unwrap();
        provider_rpc::dispatch(
            &state,
            "issueTrackers.bindProject",
            &json!({"projectId": proj_id, "binding": {"tracker": "jira", "scope": "ENG"}}),
        )
        .await
        .unwrap()
        .unwrap();

        let listed = provider_rpc::dispatch(
            &state,
            "issues.list",
            &json!({"projectId": proj_id, "state": "open", "host": "atlassian.net"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(listed["errors"][0]["projectTitle"], "Web (ENG)");
    }
}

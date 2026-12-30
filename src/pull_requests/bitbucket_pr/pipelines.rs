//! Status URLs are untrusted. Only use the build number, then verify the
//! pipeline's actual commit with Bitbucket before repeating a completed run.
use super::{request, trimmed, Repository};
use serde_json::{json, Value};
use std::collections::HashMap;

fn locate<'a>(repo: &str, check: &'a Value) -> Option<(String, &'a str)> {
    let link = url::Url::parse(check["url"].as_str()?).ok()?;
    if link.origin().ascii_serialization() != "https://bitbucket.org" {
        return None;
    }
    let mut path = link.path().trim_start_matches('/').splitn(3, '/');
    if !repo.eq_ignore_ascii_case(&format!("{}/{}", path.next()?, path.next()?)) {
        return None;
    }
    let rest = path.next()?;
    let run = if rest == "addon/pipelines/home" {
        link.fragment()?.strip_prefix("!/results/")?
    } else {
        rest.strip_prefix("pipelines/results/")?
    };
    let number = run.split(['/', '#']).next()?;
    if number.is_empty() || number.starts_with('0') || !number.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((number.to_owned(), check["nativeId"].as_str()?))
}

fn target(raw: &Value) -> Option<Value> {
    if raw["has_variables"] == true {
        return None;
    }
    let t = &raw["target"];
    let hash = trimmed(&t["commit"]["hash"])?;
    let kind = t["type"].as_str()?;
    let mut body = json!({"type":kind,"commit":{"type":"commit","hash":hash}});
    let selector = &t["selector"];
    match kind {
        "pipeline_ref_target" => {
            body["ref_type"] = json!(trimmed(&t["ref_type"])?);
            body["ref_name"] = json!(trimmed(&t["ref_name"])?);
        }
        "pipeline_commit_target" => {}
        "pipeline_pullrequest_target" => {
            let id = &t["pullrequest"]["id"];
            if !id.is_u64() && !id.is_string() {
                return None;
            }
            body["pullrequest"] =
                json!({"id":id.as_str().map(str::to_owned).unwrap_or_else(||id.to_string())});
            body["source"] = json!(trimmed(&t["source"])?);
            body["destination"] = json!(trimmed(&t["destination"])?);
            body["destination_commit"] = json!({"hash":trimmed(&t["destination_commit"]["hash"])?});
            body["commit"] = json!({"hash":hash});
            body["selector"] = json!({"type":trimmed(&selector["type"])?});
            if let Some(pattern) = trimmed(&selector["pattern"]) {
                body["selector"]["pattern"] = json!(pattern)
            }
            return Some(body);
        }
        _ => return None,
    }
    if let Some(pattern) = trimmed(&selector["pattern"]).filter(|_| selector["type"] == "custom") {
        body["selector"] = json!({"type":"custom","pattern":pattern});
    } else if kind == "pipeline_commit_target" {
        return None;
    }
    Some(body)
}

async fn repeat(path: &str, number: &str, commit: &str) -> Result<(), String> {
    let raw = request("GET", &format!("{path}/pipelines/{number}"), None)
        .await
        .map_err(|e| match e.reason {
            "not-found" => format!("Bitbucket has no pipeline {number} in this repository."),
            _ => e.detail,
        })?;
    let data: Value =
        serde_json::from_str(&raw).map_err(|_| "Bitbucket returned an unreadable pipeline.")?;
    if !data["target"]["commit"]["hash"]
        .as_str()
        .is_some_and(|v| v.eq_ignore_ascii_case(commit))
    {
        return Err("This check links to a pipeline that built another commit.".into());
    }
    if !data["state"]["name"]
        .as_str()
        .is_some_and(|s| s.eq_ignore_ascii_case("COMPLETED"))
    {
        return Err("This pipeline has not finished, so there is nothing to re-run.".into());
    }
    let target = target(&data)
        .ok_or("Bitbucket's API cannot repeat this pipeline as it ran. Re-run it in Bitbucket.")?;
    request(
        "POST",
        &format!("{path}/pipelines/"),
        Some(json!({"target":target})),
    )
    .await
    .map_err(|e| e.detail)?;
    Ok(())
}

pub(super) async fn rerun(repo: &Repository<'_>, checks: &[Value]) -> Result<Value, Value> {
    let (path, _) = repo
        .path()
        .map_err(|e| e.to_error("rerunChecks", "rerunChecks"))?;
    let mut outcomes = HashMap::new();
    let mut rows = Vec::new();
    for check in checks {
        let detail = if let Some(key) = locate(repo.repository, check) {
            match outcomes.entry(key) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let result = repeat(&path, &e.key().0, e.key().1).await.err();
                    e.insert(result)
                }
            }
            .clone()
        } else {
            Some(
                "This check does not link to a Bitbucket Pipelines run in this repository."
                    .to_owned(),
            )
        };
        rows.push(json!({"name":check["name"],"rerun":detail.is_none(),"detail":detail}))
    }
    Ok(Value::Array(rows))
}

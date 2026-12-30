//! GitHub intersects repository settings with every rule on the target branch.
use super::{error, failure};
use crate::provider_rpc::{Failure, Github, Reply};
use serde_json::{json, Value};
use std::collections::HashSet;

fn restrict(methods: &mut Value, branch: &Value) {
    if branch["refUpdateRule"]["requiresLinearHistory"] == true {
        methods["merge"] = json!(false);
    }
    for rule in branch["rules"]["nodes"].as_array().into_iter().flatten() {
        if rule["type"] == "REQUIRED_LINEAR_HISTORY" {
            methods["merge"] = json!(false);
        }
        let params = &rule["parameters"];
        if params["__typename"] != "PullRequestParameters" {
            continue;
        }
        if let Some(allowed) = params["allowedMergeMethods"].as_array() {
            for method in ["merge", "squash", "rebase"] {
                if !allowed.iter().any(|v| v == &method.to_ascii_uppercase()) {
                    methods[method] = json!(false);
                }
            }
        }
    }
}

pub(super) async fn capabilities(
    gh: &Github<'_>,
    repo: &str,
    op: &str,
    branch: &str,
    prefetched: Option<&Value>,
) -> Reply {
    let (owner, name) = repo
        .split_once('/')
        .ok_or_else(|| failure(op, Failure::Invalid))?;
    let page = async |after: Option<&str>| {
        let response=gh.graphql(include_str!("PullRequestBaseMergeRules.graphql"),json!({"owner":owner,"name":name,"ref":format!("refs/heads/{branch}"),"after":after})).await.map_err(|e|failure(op,e))?;
        response
            .get("repository")
            .filter(|v| v.is_object())
            .cloned()
            .ok_or_else(|| failure(op, Failure::NotFound))
    };
    let fetched;
    let (repository, mut reference) = if let Some(r) = prefetched {
        (r, r["pullRequest"]["baseRef"].clone())
    } else {
        fetched = page(None).await?;
        (&fetched, fetched["ref"].clone())
    };
    let mut methods = json!({"merge":repository["mergeCommitAllowed"],"squash":repository["squashMergeAllowed"],"rebase":repository["rebaseMergeAllowed"]});
    let mut seen = HashSet::new();
    loop {
        restrict(&mut methods, &reference);
        let info = &reference["rules"]["pageInfo"];
        if info["hasNextPage"] != true {
            return Ok(methods);
        }
        let cursor = info["endCursor"]
            .as_str()
            .filter(|s| seen.insert(s.to_string()))
            .ok_or_else(|| error(op, "Invalid rules cursor."))?;
        reference = page(Some(cursor)).await?["ref"].take();
        if reference["rules"].is_null() {
            return Err(failure(op, Failure::NotFound));
        }
    }
}

pub(super) async fn for_pr(gh: &Github<'_>, repo: &str, op: &str, data: &Value) -> Reply {
    let repository = &data["repository"];
    let pr = &repository["pullRequest"];
    let base = pr["baseRefName"].as_str().unwrap_or_default();
    let branch = pr["stack"]["baseRefName"].as_str().unwrap_or(base);
    capabilities(gh, repo, op, branch, (base == branch).then_some(repository)).await
}

pub(super) fn select(branch: &str, methods: &Value, input: &Value) -> Result<&'static str, Value> {
    let allowed: Vec<_> = ["merge", "squash", "rebase"]
        .into_iter()
        .filter(|&m| methods[m] == true)
        .collect();
    let Some(&first) = allowed.first() else {
        return Err(error(
            "runAction",
            &format!("No merge method is allowed for {branch}."),
        ));
    };
    let requested = input["mergeMethod"].as_str().unwrap_or(first);
    allowed.iter().copied().find(|&m|m==requested).ok_or_else(||error("runAction",&format!("The {requested} merge method is unavailable for {branch}. Allowed methods: {}.",allowed.join(", "))))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn branch_rules_only_narrow_repository_permissions() {
        let mut methods = json!({"merge":true,"squash":true,"rebase":false});
        restrict(
            &mut methods,
            &json!({"rules":{"nodes":[{"type":"REQUIRED_LINEAR_HISTORY"},{"parameters":{"__typename":"PullRequestParameters","allowedMergeMethods":["MERGE","SQUASH","REBASE"]}}]}}),
        );
        assert_eq!(select("main", &methods, &json!({})).unwrap(), "squash");
        for method in ["merge", "rebase"] {
            assert!(select("main", &methods, &json!({"mergeMethod":method})).is_err());
        }
    }
}

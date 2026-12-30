use super::*;
mod positions;

fn forge_error(e: &Value) -> String {
    if e["_tag"] == "PullRequestOperationError" {
        format!(
            "Pull request operation {} failed: {}",
            e["operation"].as_str().unwrap_or(""),
            e["detail"].as_str().unwrap_or("")
        )
    } else {
        provider_message(e)
    }
}

struct Pr<'a, S> {
    host: &'a Arc<S>,
    identity: Value,
    reference: Value,
}

impl<S: McpHost> Pr<'_, S> {
    async fn rpc(&self, method: &str, extra: Value) -> Result<Value, String> {
        let mut params = self.reference.clone();
        params.as_object_mut().unwrap().extend(
            extra
                .as_object()
                .into_iter()
                .flatten()
                .map(|(k, v)| (k.clone(), v.clone())),
        );
        self.host
            .provider_dispatch(format!("pullRequests.{method}"), params)
            .await
            .unwrap_or(Err(Value::Null))
            .map_err(|e| forge_error(&e))
    }

    async fn update(&self, args: &Value) -> Result<Value, String> {
        let changes = fields(args, &["title", "body"]);
        if changes.as_object().is_some_and(|o| !o.is_empty()) {
            self.rpc("update", changes).await?;
        }
        for (key, applied) in [("addLabels", true), ("removeLabels", false)] {
            if let Some(labels) = args.get(key) {
                self.rpc("setLabels", json!({"labels":labels,"applied":applied}))
                    .await?;
            }
        }
        if let Some(names) = args["requestReviewers"].as_array() {
            let mut reviewers = Vec::new();
            for name in names.iter().filter_map(Value::as_str) {
                let result = self
                    .rpc("reviewerCandidates", json!({"query":name}))
                    .await?;
                let candidate = rows(&result["candidates"])
                    .iter()
                    .find(|c| {
                        ["login", "id"]
                            .iter()
                            .any(|k| c[*k].as_str().is_some_and(|s| s.eq_ignore_ascii_case(name)))
                    })
                    .ok_or_else(|| {
                        format!("No reviewer named {name} can be requested on this PR.")
                    })?;
                reviewers.push(fields(candidate, &["id", "kind"]));
            }
            self.rpc(
                "requestReviewers",
                json!({"reviewers":reviewers,"requested":true}),
            )
            .await?;
        }
        if let Some(ready) = args["ready"].as_bool() {
            self.rpc(
                "runAction",
                json!({"action":if ready {"ready"} else {"draft"}}),
            )
            .await?;
        }
        if let Some(state) = args["state"].as_str() {
            self.rpc(
                "runAction",
                json!({"action":if state=="closed" {"close"} else {"reopen"}}),
            )
            .await?;
        }
        Ok(self.identity.clone())
    }

    async fn respond(&self, args: &Value) -> Result<Value, String> {
        match (
            args.get("reviewThreadId"),
            args.get("body"),
            args.get("resolved"),
        ) {
            (Some(id), Some(body), Some(resolved)) => {
                // Share the permission and subject check. The two mutations still
                // run in order, so a lost reply can never resolve a conversation.
                let result = self
                    .rpc(
                        "respondToThread",
                        json!({"threadId":id, "body":body, "resolved":resolved}),
                    )
                    .await?;
                if let Some(error) = result.get("resolutionError") {
                    let detail = forge_error(error);
                    return Err(format!("The reply was posted, but setting resolved failed: {detail} Retry without body."));
                }
            }
            (Some(id), Some(body), None) => {
                self.rpc("replyToThread", json!({"threadId":id,"body":body}))
                    .await?;
            }
            (Some(id), None, Some(resolved)) => {
                self.rpc(
                    "setThreadResolution",
                    json!({"threadId":id,"resolved":resolved}),
                )
                .await?;
            }
            (None, Some(body), None) => {
                self.rpc("comment", json!({"body":body})).await?;
            }
            _ => return Err("Pass body, or reviewThreadId with resolved.".into()),
        }
        let mut result = self.identity.clone();
        result["replied"] = json!(args.get("body").is_some());
        result["resolved"] = args["resolved"].clone();
        Ok(result)
    }

    async fn review(&self, args: &Value) -> Result<Value, String> {
        let comments = rows(&args["comments"]);
        let mut placed = vec![None; comments.len()];
        let mut page = json!({});
        for _ in 0..10 {
            if placed.iter().all(Option::is_some) {
                break;
            }
            let diff = self.rpc("diff", page).await?;
            let patch = diff["patch"].as_str().unwrap_or("");
            for (slot, comment) in placed.iter_mut().zip(comments) {
                if slot.is_none() {
                    *slot = positions::draft(patch, comment);
                }
            }
            if diff["nextCursor"].is_null() {
                break;
            }
            page = json!({"cursor":diff["nextCursor"]});
        }
        if let Some(i) = placed.iter().position(Option::is_none) {
            let c = &comments[i];
            return Err(format!("{} line {} ({} side) is not in this PR's diff. Comment on a changed line or one shown around it.", c["path"].as_str().unwrap_or(""), c.get("startLine").unwrap_or(&c["line"]), c["side"].as_str().unwrap_or("new")));
        }
        self.rpc("submitReview",json!({"verdict":args["verdict"],"body":args["body"].as_str().unwrap_or(""),"comments":placed})).await?;
        Ok(self.identity.clone())
    }

    async fn merge(&self, args: &Value) -> Result<Value, String> {
        let mut op = json!({"action":if args["auto"]==true {"enable-auto-merge"} else {"merge"},"expectedHeadSha":args["expectedHeadSha"]});
        if let Some(method) = args.get("method") {
            op["mergeMethod"] = method.clone()
        }
        if args["stack"] == true {
            let stack = self.rpc("stack", json!({"bypassCache":true})).await?;
            let layers = rows(&stack["layers"]);
            let number = &self.identity["number"];
            let end=layers.iter().position(|l|l["number"]==*number).ok_or_else(||format!("PR #{number} has no open PR below it to stack with, or this host has no native stacks. Merge it without stack."))?;
            let mut pins = Vec::new();
            for l in layers[..=end].iter().filter(|l| l["state"] != "merged") {
                let actual = l["headSha"].as_str();
                let expected = args["expectedHeadSha"].as_str().unwrap_or("");
                let head = if l["number"] == *number {
                    let prefix =
                        expected.len() >= 7 && expected.bytes().all(|b| b.is_ascii_hexdigit());
                    actual
                        .filter(|h| {
                            *h == expected
                                || prefix
                                    && h.get(..expected.len())
                                        .is_some_and(|p| p.eq_ignore_ascii_case(expected))
                        })
                        .unwrap_or(expected)
                } else {
                    actual.ok_or_else(||format!("The host did not report PR #{}'s head, so the stack cannot be pinned. Try again.",l["number"]))?
                };
                pins.push(json!({"number":l["number"],"headSha":head}));
            }
            op["stackNumber"] = stack["number"].clone();
            op["expectedStackHeads"] = json!(pins);
        }
        op["replyWithSummary"] = json!(true);
        let summary = self.rpc("runAction", op).await?;
        let mut result = self.identity.clone();
        if summary["state"] == "merged" {
            result["state"] = summary["state"].clone();
        } else {
            // Once the host accepted the mutation, a failed status read must not
            // invite the agent to submit another merge.
            match self.rpc("summary", json!({"allowStale":false})).await {
                Ok(fresh) => result["state"] = fresh["state"].clone(),
                Err(error) => {
                    let (action, retry) = if args["auto"] == true {
                        ("Auto-merge is on", "enable it")
                    } else {
                        ("The host accepted the merge", "merge")
                    };
                    result["state"] = Value::Null;
                    result["note"] = json!(format!("{action}, but reading the PR afterwards failed: {error} Do not {retry} again. pull_request_read shows its state."));
                }
            }
        }
        if result["state"] == "merged" {
            result["next"] = json!("A merged or closed PR can settle this thread when your turn ends. If you leave work unfinished or need the user's answer, first call t3_thread_organize with action unsettle to keep it open. A later wake clears that, so call it again if that turn also leaves something open.");
        }
        Ok(result)
    }
}

pub(super) async fn call<S: McpHost>(
    host: &Arc<S>,
    caller: &Caller,
    name: &str,
    args: &Value,
) -> Outcome {
    writer(&**host, caller).await?;
    require_pull_requests(caller)?;
    match name {
        "pull_request_update"
            if [
                "title",
                "body",
                "ready",
                "state",
                "addLabels",
                "removeLabels",
                "requestReviewers",
            ]
            .iter()
            .all(|k| args.get(*k).is_none()) =>
        {
            return Err(tagged(
                "PullRequestNothingToDoError",
                "Pass title, body, ready, state, addLabels, removeLabels, or requestReviewers.",
            ))
        }
        "pull_request_respond"
            if args["body"].is_null()
                && (args["reviewThreadId"].is_null() || args["resolved"].is_null()) =>
        {
            return Err(tagged(
                "PullRequestNothingToDoError",
                "Pass body, or reviewThreadId with resolved.",
            ))
        }
        "pull_request_respond"
            if args["reviewThreadId"].is_null() && !args["resolved"].is_null() =>
        {
            return Err(tagged(
                "PullRequestNothingToDoError",
                "resolved needs reviewThreadId.",
            ))
        }
        _ => {}
    }
    let row = thread(&**host, caller, &Value::Null, false, false).await?;
    let project = project_for(host, &row).await;
    if project.is_null() {
        return Err(tagged(
            "PullRequestProjectNotFoundError",
            format!("No project in this environment is a checkout of {}, so its pull requests cannot be read here. Add one with t3_project_create.", args["repository"].as_str().unwrap_or("")),
        ));
    }
    if name == "pull_request_create" {
        return create(host, &row, &project, args).await;
    }
    let branch = if row["branchPullRequest"].is_object() {
        Some(&row["branchPullRequest"])
    } else {
        rows(&row["pullRequests"]).iter().rev().find(|l| {
            l["source"] == "created"
                && (l["snapshot"].is_null() || l["snapshot"]["headBranch"] == row["branch"])
        })
    };
    let mut named = if args.get("number").is_some() {
        fields(args, &["repository", "number"])
    } else {
        fields(branch.ok_or_else(||tagged("PullRequestBranchHasNoneError", "This thread's branch has no known PR. Pass number, or open one with pull_request_create."))?,&["repository","number"])
    };
    if named["repository"].is_null() {
        if let Some((_, repo)) = project["repositoryIdentity"]["canonicalKey"]
            .as_str()
            .and_then(|k| k.split_once('/'))
        {
            named["repository"] = json!(repo)
        }
    }
    let identity = target::resolve(&named, &project["repositoryIdentity"])?;
    let mut reference = fields(&identity, &["host", "repository", "number"]);
    reference["projectId"] = row["projectId"].clone();
    let pr = Pr {
        host,
        identity,
        reference,
    };
    if args["number"].is_null()
        && row["branchPullRequest"].is_null()
        && branch.is_some_and(|l| l["snapshot"].is_null())
        && pr
            .rpc("summary", json!({}))
            .await
            .map_err(|e| tagged("PullRequestForgeError", e))?["headBranch"]
            != row["branch"]
    {
        return Err(tagged(
            "PullRequestBranchHasNoneError",
            "This thread's branch has no known PR. Pass number, or open one with pull_request_create.",
        ));
    }
    match name {
        "pull_request_update" => pr.update(args).await,
        "pull_request_respond" => pr.respond(args).await,
        "pull_request_review" => pr.review(args).await,
        "pull_request_merge" => pr.merge(args).await,
        _ => unreachable!(),
    }
    .map_err(|e| tagged("PullRequestForgeError", e))
}

async fn create<S: McpHost>(host: &Arc<S>, row: &Value, project: &Value, args: &Value) -> Outcome {
    let mut input = fields(args, &["title", "body", "base", "draft", "private"]);
    input["cwd"] = row
        .get("worktreePath")
        .filter(|p| p.is_string())
        .unwrap_or(&project["workspaceRoot"])
        .clone();
    let created = host
        .workspace_call("git.createPullRequest".into(), input)
        .await
        .map_err(|e| {
            tagged(
                "PullRequestForgeError",
                e["message"]
                    .as_str()
                    .unwrap_or("Could not open the pull request."),
            )
        })?;
    if created["url"].is_null() {
        return Err(tagged(
            "PullRequestForgeError",
            "The host accepted the PR but does not list it yet. Find it with pull_request_list.",
        ));
    }
    let mut result = target::resolve(&created, &project["repositoryIdentity"])?;
    if args["draft"] == true && created["draftOnCreate"] != true {
        let mut reference = fields(&result, &["host", "repository", "number"]);
        reference["projectId"] = row["projectId"].clone();
        let pr = Pr {
            host,
            identity: result.clone(),
            reference,
        };
        let draft = async {
            if created["created"] == true
                || pr.rpc("summary", json!({"allowStale":false})).await?["isDraft"] != true
            {
                pr.rpc("runAction", json!({"action":"draft"})).await?;
            }
            Ok::<_, String>(())
        }
        .await;
        draft.map_err(|e|tagged("PullRequestForgeError", format!("Git manager failed in createPullRequest: Opened the pull request, but could not make it a draft: {e}")))?;
    }
    let mut stack = Value::Null;
    let mut note = None;
    if args["stack"] != false && result["host"] == "github.com" {
        let mut reference = fields(&result, &["host", "repository", "number"]);
        reference["projectId"] = row["projectId"].clone();
        let pr = Pr {
            host,
            identity: result.clone(),
            reference,
        };
        match pr.rpc("linkStack", json!({})).await {
            Ok(value) => stack = value,
            Err(e) => note = Some(format!("It is open, but not in a native stack: {e}")),
        }
    }
    if !visible(row).iter().any(|l| same(l, &result)) {
        let mut command = result.clone();
        command["source"] = json!("created");
        dispatch(
            host,
            row,
            "thread.pull-request.link",
            "mcp-pr-create",
            command,
            "Could not link the pull request.",
        )
        .await?;
        sync_link(host, row, &result).await;
    }
    if let Some(head_branch) = created.get("headBranch").filter(|v| v.is_string()) {
        result["headBranch"] = head_branch.clone();
    } else if let Some(branch) = row.get("branch").filter(|v| v.is_string()) {
        result["headBranch"] = branch.clone();
    }
    result["created"] = created["created"].clone();
    if !stack.is_null() {
        result["stack"] = stack;
    }
    if let Some(note) = note {
        result["note"] = json!(note);
    }
    if row["lineage"]["relationshipToParent"] == "subagent" {
        result["next"] = json!(REPORT)
    }
    Ok(result)
}

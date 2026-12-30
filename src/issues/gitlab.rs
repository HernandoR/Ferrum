//! Batch reads for linked GitLab issues. Never issue an unfiltered list.
use super::{error, trimmed, unsupported, Reply};
use serde_json::{json, Value};
use tokio::io::AsyncReadExt;

fn actor(user: &Value) -> Option<Value> {
    Some(
        json!({"login":trimmed(&user["username"])?,"name":trimmed(&user["name"]),"avatarUrl":trimmed(&user["avatar_url"])}),
    )
}

fn summary(row: &Value, scope: &str, host: &str) -> Option<Value> {
    let key = row["iid"].as_u64()?.to_string();
    let state = if trimmed(&row["state"]).is_some_and(|s| s.eq_ignore_ascii_case("closed")) {
        json!({"category":"closed","name":"Closed"})
    } else {
        json!({"category":"open","name":"Open"})
    };
    let labels=row["labels"].as_array().into_iter().flatten().filter_map(|l|{
        if l.is_string(){Some(json!({"name":trimmed(l)?,"color":null}))}
        else{Some(json!({"name":trimmed(&l["name"])?,"color":trimmed(&l["color"]),"description":trimmed(&l["description"])}))}
    }).collect::<Vec<_>>();
    let assignees = row["assignees"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(actor)
        .collect::<Vec<_>>();
    Some(
        json!({"tracker":"gitlab","scope":scope,"host":host,"key":key,"displayKey":format!("#{key}"),
        "title":row["title"].as_str()?,"url":row["web_url"].as_str()?,"state":state,"author":actor(&row["author"]),
        "createdAt":row["created_at"].as_str()?,"updatedAt":row["updated_at"].as_str()?,"closedAt":trimmed(&row["closed_at"]),
        "commentCount":row["user_notes_count"].as_u64().unwrap_or(0),"labels":labels,"assignees":assignees}),
    )
}

pub(super) async fn summaries(cwd: &str, input: &Value) -> Reply {
    let scope = trimmed(&input["scope"]).ok_or_else(unsupported)?;
    let remote = crate::login_shell::tokio_command("git")
        .args(["remote", "get-url", "origin"])
        .current_dir(cwd)
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|_| unsupported())?;
    let url = std::str::from_utf8(&remote.stdout)
        .map_err(|_| unsupported())?
        .trim();
    let (host, _) =
        crate::repository_identity::parse_git_remote_host(url).ok_or_else(unsupported)?;
    // Do not let a caller route the project's credentials to another host.
    if !remote.status.success()
        || host.starts_with('-')
        || !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-:".contains(&b))
        || trimmed(&input["host"]).is_some_and(|h| !host.eq_ignore_ascii_case(h))
        || crate::repository_identity::recognize_remote(url) != Some("gitlab")
        || scope.split('/').any(|part| matches!(part, "" | "." | ".."))
    {
        return Err(unsupported());
    }
    let mut ids = Vec::new();
    for key in input["keys"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(trimmed)
    {
        if key.bytes().all(|b| b.is_ascii_digit())
            && !key.starts_with('0')
            && key.parse::<u64>().is_ok_and(|n| n < 1 << 53)
            && !ids.contains(&key)
        {
            ids.push(key);
        }
    }
    let encoded = url::form_urlencoded::byte_serialize(scope.as_bytes()).collect::<String>();
    let mut pending = vec![ids.as_slice()];
    let mut items = Vec::new();
    const LIMIT: usize = 8_000_000;
    let failure = || error("summaries", "The GitLab issues could not be read.");
    while let Some(batch) = pending.pop() {
        if batch.is_empty() {
            continue;
        }
        let mut path = format!(
            "projects/{encoded}/issues?scope=all&per_page={}",
            batch.len()
        );
        for id in batch {
            path.push_str("&iids%5B%5D=");
            path.push_str(id);
        }
        let mut child = crate::login_shell::tokio_command("glab")
            .args(["api", "--hostname", &host, &path])
            .current_dir(cwd)
            .stdin(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| failure())?;
        let mut bytes = Vec::new();
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            child
                .stdout
                .take()
                .unwrap()
                .take((LIMIT + 1) as u64)
                .read_to_end(&mut bytes)
                .await?;
            if bytes.len() <= LIMIT && !child.wait().await?.success() {
                return Err(std::io::Error::other("glab failed"));
            }
            Ok(())
        })
        .await
        .map_err(|_| failure())?
        .map_err(|_| failure())?;
        if bytes.len() > LIMIT {
            if batch.len() > 1 {
                let (a, b) = batch.split_at(batch.len() / 2);
                pending.extend([b, a]);
            }
            continue;
        }
        let rows: Vec<Value> = serde_json::from_slice(&bytes).map_err(|_| failure())?;
        items.extend(
            rows.iter()
                .filter_map(|row| summary(row, scope, &host))
                .filter(|v| batch.contains(&v["key"].as_str().unwrap_or_default())),
        );
    }
    Ok(Value::Array(items))
}

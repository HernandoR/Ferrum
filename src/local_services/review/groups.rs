//! A grouped preview shares Git processes but returns independently cacheable
//! file sources. A missing section is retried by the client as a single file.
use super::{cwd, hash_diff, iso_now, read, read_preview};
use serde_json::{json, Value};
use std::collections::HashSet;

pub(super) fn pathspecs(input: &Value) -> Vec<String> {
    let files = input["files"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_else(|| std::slice::from_ref(&input["file"]));
    files
        .iter()
        .flat_map(|file| {
            ["path", "previousPath"]
                .into_iter()
                .filter_map(|key| file[key].as_str())
        })
        .map(|path| format!(":(top,literal){path}"))
        .collect()
}

pub(super) async fn read_group(input: &Value, files: &Value) -> Result<Value, Value> {
    let requested = cwd(input)?;
    let invalid = || json!({"_tag":"Die","defect":"Invalid review file group"});
    let files = files
        .as_array()
        .filter(|f| (1..=32).contains(&f.len()))
        .ok_or_else(invalid)?;
    let kind = files[0]["sourceKind"].as_str().ok_or_else(invalid)?;
    if !matches!(kind, "working-tree" | "branch-range" | "commit")
        || files.iter().any(|file| {
            file["path"].as_str().is_none_or(str::is_empty)
                || !matches!(
                    file.get("previousPath"),
                    Some(Value::Null | Value::String(_))
                )
        })
    {
        return Err(invalid());
    }
    if files.iter().any(|f| f["sourceKind"] != kind) {
        return Err(
            json!({"_tag":"GitCommandError","operation":"GitVcsDriver.getReviewDiffPreview",
            "command":"git diff","cwd":requested,"detail":"Review source selectors must agree."}),
        );
    }
    let mut result = json!({"cwd":requested,"generatedAt":iso_now(),"sources":[]});
    let paths = pathspecs(input);
    if paths.join(" ").encode_utf16().count() > 8_000 {
        return Ok(result);
    }
    let Some(root) = read(requested, &["rev-parse", "--show-toplevel"]).await else {
        return Ok(result);
    };
    // Never stage untracked files alongside already tracked paths. Otherwise
    // Git can pair unrelated deletes and additions into a spurious rename.
    let mut groups = [Vec::new(), Vec::new(), Vec::new()];
    if kind == "commit" {
        groups[0].extend_from_slice(files);
    } else {
        let mut args = vec!["ls-files", "--others", "--exclude-standard", "-z", "--"];
        args.extend(paths.iter().map(String::as_str));
        let Some(list) = read(&root, &args).await else {
            return Ok(result);
        };
        let new: HashSet<_> = list
            .split_terminator('\0')
            .map(|p| p.trim_end_matches('/'))
            .collect();
        for f in files {
            let group = if !f["previousPath"].is_null() {
                2
            } else if f["changeType"] != "change" && new.contains(f["path"].as_str().unwrap()) {
                1
            } else {
                0
            };
            groups[group].push(f.clone());
        }
    }
    let mut sources = Vec::new();
    for (i, part) in groups.into_iter().enumerate() {
        if part.is_empty() {
            continue;
        }
        let mut args = input.clone();
        args.as_object_mut().unwrap().remove("completionToken");
        args["file"] = part[0].clone();
        args["files"] = json!(part);
        args["trackedOnly"] = json!(i == 0 && kind != "commit");
        let preview = read_preview(&args).await?;
        if let Some(source) = preview["sources"]
            .as_array()
            .and_then(|rows| rows.iter().find(|s| s["kind"] == kind))
        {
            split(source, &part, &mut sources);
        }
    }
    result["sources"] = Value::Array(sources);
    Ok(result)
}

fn split(source: &Value, part: &[Value], result: &mut Vec<Value>) {
    let Some(stats) = source["files"].as_array() else {
        return;
    };
    let diff = source["diff"].as_str().unwrap_or_default();
    // Git prefixes every content line with a space, + or -. At column zero
    // only the section header can start with this marker.
    let mut starts = vec![0];
    starts.extend(diff.match_indices("\ndiff --git ").map(|(i, _)| i + 1));
    starts.push(diff.len());
    for file in part {
        let Some(stat) = stats
            .iter()
            .find(|s| s["path"] == file["path"] && s["previousPath"] == file["previousPath"])
        else {
            continue;
        };
        if file["changeType"] == "change" && stat["changeType"] == "deleted" {
            continue;
        }
        let path = file["path"].as_str().unwrap();
        let before = file["previousPath"].as_str().unwrap_or(path);
        let header = format!("diff --git a/{before} b/{path}\n");
        let Some(section) = starts
            .windows(2)
            .map(|p| &diff[p[0]..p[1]])
            .find(|s| s.starts_with(&header))
        else {
            continue;
        };
        let mut row = source.clone();
        row["diff"] = json!(section);
        row["files"] = json!([stat]);
        row["diffHash"] = json!(hash_diff(section, std::slice::from_ref(stat)));
        result.push(row);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, process::Command};

    fn repository() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for name in ["alpha", "beta file", "other"] {
            fs::write(dir.path().join(name), format!("before {name}\n")).unwrap();
        }
        for args in [
            &["init", "-q"][..],
            &["add", "."],
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "-qm",
                "base",
            ],
        ] {
            assert!(Command::new("git")
                .current_dir(dir.path())
                .args(args)
                .status()
                .unwrap()
                .success());
        }
        dir
    }

    #[tokio::test]
    async fn grouped_sources_match_individual_reads_and_exclude_unrequested_files() {
        let repo = repository();
        let cwd = repo.path().to_str().unwrap();
        for name in ["alpha", "beta file", "other", "untracked"] {
            fs::write(repo.path().join(name), format!("after {name}\n")).unwrap();
        }
        let files: Vec<_> = ["beta file", "alpha", "untracked", "missing"]
            .into_iter()
            .map(|path| json!({"path":path,"sourceKind":"working-tree","previousPath":null}))
            .collect();
        let group = super::super::diff_preview(&json!({"cwd":cwd,"files":files}))
            .await
            .unwrap();
        let rows = group["sources"].as_array().unwrap();
        assert_eq!(rows.len(), 3, "{group}");
        for (row, file) in rows.iter().zip(files.iter()) {
            let single = super::super::diff_preview(&json!({"cwd":cwd,"file":file}))
                .await
                .unwrap();
            assert_eq!(row, &single["sources"][0]);
            assert!(!row["diff"].as_str().unwrap().contains("after other"));
        }
    }

    #[tokio::test]
    async fn malformed_or_oversized_groups_cannot_request_the_whole_repository() {
        let f = json!({"path":"x","previousPath":null,"sourceKind":"working-tree"});
        let g = json!({"path":"y","previousPath":null,"sourceKind":"branch-range"});
        let input = json!({"cwd":"."});
        let mixed = read_group(&input, &json!([f, g])).await.unwrap_err();
        assert_eq!(mixed["detail"], "Review source selectors must agree.");
        for invalid in [json!([]), json!([{}]), json!(vec![&f; 33])] {
            assert!(read_group(&input, &invalid).await.is_err());
        }
    }
}

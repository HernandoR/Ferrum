mod listing;
mod transfer;
pub use listing::{list_ignored_files, ListingIndexes};
pub(crate) use transfer::{authorize_write, internal_path, read_file, write_file};

use serde_json::{json, Value};
use std::path::{Path, PathBuf};

type Reply = Result<Value, Value>;

fn error(kind: &str, message: String) -> Value {
    json!({"_tag": kind, "message": message})
}

fn relative(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

fn entry(root: &Path, path: &Path, ignored: bool) -> Option<Value> {
    let metadata = std::fs::symlink_metadata(path).ok()?;
    let kind = if metadata.is_dir() {
        "directory"
    } else if metadata.is_file() {
        "file"
    } else {
        return None;
    };
    let mut value = json!({"path": relative(root, path), "kind": kind});
    if ignored {
        value["ignored"] = json!(true);
    }
    Some(value)
}

fn is_ignored(root: &Path, path: &Path) -> bool {
    let Some(relative) = path.strip_prefix(root).ok() else {
        return false;
    };
    crate::login_shell::command("git")
        .args([
            "-C",
            root.to_str().unwrap_or_default(),
            "check-ignore",
            "--quiet",
            "--",
            &relative.to_string_lossy(),
        ])
        .status()
        .ok()
        .is_some_and(|status| status.success())
}

fn sorted_entries(root: &Path, directory: &Path) -> std::io::Result<Vec<Value>> {
    let mut values = std::fs::read_dir(directory)?
        .filter_map(Result::ok)
        .filter_map(|item| {
            let path = item.path();
            (path.file_name().and_then(|n| n.to_str()) != Some(".git"))
                .then(|| entry(root, &path, is_ignored(root, &path)))
                .flatten()
        })
        .collect::<Vec<_>>();
    values.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    Ok(values)
}

pub async fn metadata(input: &Value) -> Option<Reply> {
    input.get("paths")?;
    let entries = input["paths"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|path| {
            let path = path.as_str().unwrap_or_default();
            std::fs::metadata(path).ok().map(|m| {
                let kind = if m.is_file() {
                    "file"
                } else if m.is_dir() {
                    "directory"
                } else {
                    "other"
                };
                let mut value = json!({"kind": kind});
                if m.is_file() {
                    value["byteLength"] = json!(m.len());
                    if let Some(mime) = mime_type(Path::new(path)) {
                        value["mimeType"] = json!(mime);
                    }
                }
                value
            })
        })
        .collect::<Vec<_>>();
    Some(Ok(json!({"entries": entries})))
}

fn mime_type(path: &Path) -> Option<&'static str> {
    match path.extension()?.to_str()?.to_ascii_lowercase().as_str() {
        "js" | "mjs" | "cjs" => Some("text/javascript"),
        "ts" | "tsx" => Some("text/typescript"),
        "jsx" => Some("text/jsx"),
        "json" => Some("application/json"),
        "css" => Some("text/css"),
        "html" | "htm" => Some("text/html"),
        "md" => Some("text/markdown"),
        "py" => Some("text/x-python"),
        "rs" => Some("text/x-rust"),
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "gif" => Some("image/gif"),
        "svg" => Some("image/svg+xml"),
        "webp" => Some("image/webp"),
        "pdf" => Some("application/pdf"),
        _ => None,
    }
}

pub async fn browse(input: &Value) -> Option<Reply> {
    input.get("partialPath")?;
    let partial = input["partialPath"].as_str().unwrap_or_default();
    let base = input["cwd"]
        .as_str()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/"));
    let target = if Path::new(partial).is_absolute() {
        PathBuf::from(partial)
    } else {
        base.join(partial)
    };
    let directory = if target.is_dir() {
        normalize_path(target)
    } else {
        normalize_path(target.parent().unwrap_or(Path::new("/")).to_path_buf())
    };
    let entries = match sorted_entries(Path::new("/"), &directory) {
        Ok(items) => items
            .into_iter()
            .filter_map(|v| {
                let name = Path::new(v["path"].as_str()?)
                    .file_name()?
                    .to_string_lossy()
                    .into_owned();
                Some(json!({"name":name,"fullPath":directory.join(&name).to_string_lossy()}))
            })
            .collect::<Vec<_>>(),
        Err(e) => return Some(Err(error("FilesystemBrowseError", e.to_string()))),
    };
    Some(Ok(
        json!({"parentPath":directory.to_string_lossy(),"entries":entries}),
    ))
}

fn normalize_path(path: PathBuf) -> PathBuf {
    path.components().collect()
}

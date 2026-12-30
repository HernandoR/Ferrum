use super::{image_dimensions, AppState};
use crate::rpc_protocol::Reply;
use crate::{asset_grant::AssetGrant, config::ServerPaths};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use regex::Regex;
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::LazyLock,
};

pub(crate) fn file_extension(name: &str) -> String {
    Path::new(name)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .filter(|e| {
            !e.is_empty()
                && e != "part"
                && e.len() <= 10
                && e.bytes().all(|c| c.is_ascii_alphanumeric())
        })
        .unwrap_or_else(|| "bin".into())
}

fn upload_string<'a>(params: &'a Value, field: &str, max_len: usize) -> Result<&'a str, String> {
    let raw = params
        .get(field)
        .ok_or("Missing key")?
        .as_str()
        .ok_or("Expected string")?;
    let text = raw.trim();
    if text.is_empty() {
        return Err("Expected a non-blank string".into());
    }
    if text.encode_utf16().count() > max_len {
        return Err(format!(
            "Expected a value with a length of at most {max_len}"
        ));
    }
    Ok(text)
}

fn upload_size(params: &Value, limit: u64) -> Result<u64, String> {
    let size = params
        .get("sizeBytes")
        .ok_or("Missing key")?
        .as_f64()
        .ok_or("Expected number")?;
    if size.fract() != 0.0 || size.abs() > 9_007_199_254_740_991. {
        return Err("Expected an integer".into());
    }
    if size < 1. {
        return Err(format!(
            "Expected a value greater than or equal to {}",
            if size < 0. { 0 } else { 1 }
        ));
    }
    if size > limit as f64 {
        return Err(format!("Expected a value less than or equal to {limit}"));
    }
    Ok(size as u64)
}

pub(crate) const MAX_FILE_BYTES: u64 = 50 << 20;
pub(crate) const MAX_DIRECT_FILE_BYTES: u64 = 2 << 30;

pub(crate) fn upload_url(state: &AppState, params: &Value) -> Reply {
    upload_url_with_limit(state, params, MAX_DIRECT_FILE_BYTES)
}

pub(crate) fn upload_url_agent(state: &AppState, params: &Value) -> Reply {
    upload_url_with_limit(state, params, MAX_FILE_BYTES)
}

fn upload_url_with_limit(state: &AppState, params: &Value, max_file_bytes: u64) -> Reply {
    let file = params["type"] == "file";
    let ty = if file { "file" } else { "image" };
    if !file && params.get("type").is_some_and(|t| t != "image") {
        return Reply::defect("Expected \"image\"\n  at [\"type\"]".into());
    }
    let defect = |field: &str, reason: String| {
        let prefix = if file {
            "Expected \"image\"\n  at [\"type\"]\n"
        } else {
            ""
        };
        Reply::defect(format!("{prefix}{reason}\n  at [\"{field}\"]"))
    };
    let mut name = match upload_string(params, "name", 255) {
        Ok(name) => name.to_owned(),
        Err(e) => return defect("name", e),
    };
    let mime =
        if file {
            match upload_string(params, "mimeType", 100) {
                Ok(mime) => mime,
                Err(e) => return defect("mimeType", e),
            }
        } else {
            match params.get("mimeType") {
                None => return defect("mimeType", "Missing key".into()),
                Some(v) => match v.as_str() {
                    Some(mime @ ("image/gif" | "image/jpeg" | "image/png" | "image/webp")) => mime,
                    _ => return defect(
                        "mimeType",
                        "Expected \"image/gif\" | \"image/jpeg\" | \"image/png\" | \"image/webp\""
                            .into(),
                    ),
                },
            }
        };
    let size = match upload_size(params, if file { max_file_bytes } else { 10 << 20 }) {
        Ok(size) => size,
        Err(e) => return defect("sizeBytes", e),
    };
    let mut id = format!("pending-{}", uuid::Uuid::new_v4());
    if file {
        if mime
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .eq_ignore_ascii_case("image/svg+xml")
            && !name.to_ascii_lowercase().ends_with(".svg")
        {
            name.push_str(".svg");
        }
        id.push('-');
        id.push_str(&file_extension(&name));
    }
    let now = crate::platform::now_ms();
    sweep_pending(state, now);
    let expires = now + 10 * 60 * 1000;
    let claims = json!({"version":1,"kind":"attachment-upload","type":ty,"attachmentId":id,"name":name,"mimeType":mime,"sizeBytes":size,"expiresAt":expires});
    let encoded = URL_SAFE_NO_PAD.encode(crate::wire_json::compact(&claims));
    match crate::rpc::sign_asset_payload(state, &encoded) {
        Ok(signature) => Reply::Success(
            json!({"attachmentId":id,"relativeUrl":format!("/api/attachments/upload/{encoded}.{signature}"),"expiresAt":expires}),
        ),
        Err(e) => Reply::Failure(
            json!({"_tag":"Fail","error":{"_tag":"AttachmentUploadSigningKeyError","cause":{"name":"Error","message":e.to_string()}}}),
        ),
    }
}

static ID: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
    r"(?i-u)^([a-z0-9_]+(?:-[a-z0-9_]+)*)-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}(?:-([a-z0-9]{1,10}))?$"
).unwrap()
});

fn id_extension(id: &str) -> Option<String> {
    Some(ID.captures(id)?.get(2)?.as_str().to_ascii_lowercase())
}

fn pending_id(id: &str) -> bool {
    ID.captures(id)
        .is_some_and(|c| c[1].eq_ignore_ascii_case("pending"))
}

pub(crate) async fn delete_pending(state: &AppState, id: &str) {
    if !pending_id(id) {
        return;
    }
    if let Some(path) = attachment_path(&state.paths, id) {
        let mut sidecar = path.as_os_str().to_owned();
        sidecar.push(".txt");
        let _ = tokio::fs::remove_file(path).await;
        let _ = tokio::fs::remove_file(sidecar).await;
    }
}

fn sweep_pending(state: &AppState, now: i64) {
    use std::sync::atomic::Ordering;
    use std::time::UNIX_EPOCH;
    const HOUR: i64 = 3_600_000;
    if state
        .attachment_sweep_ms
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
            (last == 0 || now - last >= HOUR / 4).then_some(now)
        })
        .is_err()
    {
        return;
    }
    let Ok(entries) = std::fs::read_dir(&state.paths.attachments) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let age = if name.ends_with(".part") {
            HOUR
        } else {
            let stem = name
                .strip_suffix(".txt")
                .filter(|s| s.contains('.'))
                .unwrap_or(name);
            if !stem.rsplit_once('.').is_some_and(|(id, _)| pending_id(id)) {
                continue;
            }
            24 * HOUR
        };
        if entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .is_some_and(|t| now - t.as_millis() as i64 > age)
        {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

pub(super) fn attachment_path(paths: &ServerPaths, id: &str) -> Option<PathBuf> {
    if id.is_empty() || id.contains(['/', '\\', '.', '\0']) {
        return None;
    }
    let candidate = |ext: &str| paths.attachments.join(format!("{id}.{ext}"));
    let stored_file = |p: &Path| p.symlink_metadata().is_ok_and(|m| m.is_file());
    if let Some(ext) = id_extension(id) {
        let path = candidate(&ext);
        return stored_file(&path).then_some(path);
    }
    [
        "avif", "bmp", "gif", "heic", "heif", "ico", "jpeg", "jpg", "png", "svg", "tiff", "webp",
        "bin",
    ]
    .iter()
    .map(|ext| candidate(ext))
    .find(|p| stored_file(p))
}

// hostPreviewMimeTypeFromExtension in the pinned client. Selection for an inline grant
// depends on the stored extension, independent of the supplied filename and MIME type.
fn inline_mime(ext: &str) -> Option<&'static str> {
    Some(match ext {
        "avif" => "image/avif",
        "bmp" => "image/bmp",
        "gif" => "image/gif",
        "heic" => "image/heic",
        "heif" => "image/heif",
        "ico" => "image/x-icon",
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "svg" => "image/svg+xml",
        "tif" | "tiff" => "image/tiff",
        "webp" => "image/webp",
        "avi" => "video/x-msvideo",
        "mp4" | "m4v" => "video/mp4",
        "mkv" => "video/x-matroska",
        "mov" => "video/quicktime",
        "ogv" => "video/ogg",
        "webm" => "video/webm",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" | "oga" | "opus" => "audio/ogg",
        "flac" => "audio/flac",
        "aac" => "audio/aac",
        "m4a" => "audio/mp4",
        "aiff" => "audio/aiff",
        "weba" => "audio/webm",
        "pdf" => "application/pdf",
        "htm" | "html" => "text/html",
        "ttf" => "font/ttf",
        "otf" => "font/otf",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "zip" => "application/zip",
        "jar" => "application/java-archive",
        "tar" => "application/x-tar",
        "gz" | "tgz" => "application/gzip",
        "sqlite" | "sqlite3" | "db" => "application/vnd.sqlite3",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "odt" => "application/vnd.oasis.opendocument.text",
        "ods" => "application/vnd.oasis.opendocument.spreadsheet",
        "odp" => "application/vnd.oasis.opendocument.presentation",
        "rtf" => "application/rtf",
        "epub" => "application/epub+zip",
        "ipynb" => "application/x-ipynb+json",
        _ => return None,
    })
}

pub(crate) fn prepare(paths: &ServerPaths, params: &Value) -> Result<AssetGrant, Value> {
    let Some(resource) = params.get("resource").and_then(Value::as_object) else {
        return Err(defect(crate::control::ASSET_RESOURCE_DEFECT));
    };
    let tag = resource
        .get("_tag")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let path = resource
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !matches!(
        tag,
        "workspace-file"
            | "media-file"
            | "draft-workspace-file"
            | "attachment"
            | "tool-output-image"
            | "project-favicon"
            | "native-app-icon"
            | "environment-theme-background"
            | "github-media"
    ) || matches!(
        tag,
        "media-file" | "workspace-file" | "draft-workspace-file"
    ) && path.is_empty()
    {
        return Err(defect(crate::control::ASSET_RESOURCE_DEFECT));
    }
    let file_path = match tag {
        "draft-workspace-file" => resource
            .get("cwd")
            .and_then(Value::as_str)
            .map(|cwd| crate::rpc::expand_user_path(cwd).join(path)),
        "media-file" | "workspace-file" => Some(crate::rpc::expand_user_path(path)),
        _ => None,
    };
    let expires = crate::platform::now_ms() as u64 + 3_600_000;
    if tag == "attachment" {
        return attachment_grant(paths, &params["resource"], expires);
    }
    if matches!(tag, "draft-workspace-file" | "media-file")
        && params["resource"]["disposition"] == "attachment"
    {
        return file_download(paths, &params["resource"], tag, path, expires);
    }
    if tag == "draft-workspace-file"
        && Path::new(path).is_relative()
        && is_draft_image(Path::new(path))
    {
        return draft_image_grant(paths, &params["resource"], expires);
    }
    // Legacy inline grants may name a file before it exists. Refuse protected
    // targets now and check the resolved file again when the grant is used.
    if let Some(file) = file_path.as_deref() {
        let resolved = file.canonicalize().unwrap_or_else(|_| file.to_owned());
        if crate::local_services::files::internal_path(&resolved, paths) {
            return Err(asset_error(
                "AssetWorkspaceAssetNotFoundError",
                &params["resource"],
            ));
        }
    }
    let claims = json!({"version":1,"kind":tag,"filePath":file_path.as_ref().map(|p|p.to_string_lossy().into_owned()).unwrap_or_default(),"expiresAt":expires});
    let name = Path::new(path)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("asset");
    let revision = file_path
        .as_ref()
        .and_then(|p| std::fs::metadata(p).ok())
        .map(|m| {
            format!(
                "{}:{}",
                m.len(),
                m.modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|t| t.as_nanos())
                    .unwrap_or(0)
            )
        });
    Ok(AssetGrant {
        claims,
        name: name.to_owned(),
        source_path: file_path,
        revision,
        dimensions: None,
    })
}

/// A download can be a file of any MIME type. Bind its grant to the approved
/// regular file, not to whatever a path or symlink might resolve to later.
fn file_download(
    paths: &ServerPaths,
    resource: &Value,
    tag: &str,
    path: &str,
    expires: u64,
) -> Result<AssetGrant, Value> {
    let missing = || asset_error("AssetWorkspaceAssetNotFoundError", resource);
    let requested = crate::rpc::expand_user_path(path);
    if path.starts_with("//") || path.starts_with(r"\") {
        return Err(missing());
    }
    let file = if requested.is_absolute() {
        let file = requested.canonicalize().map_err(|_| missing())?;
        if !allowed_file(paths, &file) {
            return Err(missing());
        }
        file
    } else {
        let cwd = resource["cwd"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(missing)?;
        if tag != "draft-workspace-file" || cwd.starts_with("//") || cwd.starts_with(r"\") {
            return Err(missing());
        }
        workspace_image(paths, &crate::rpc::expand_user_path(cwd), &requested)
            .ok_or_else(missing)?
    };
    let metadata = file.metadata().map_err(|_| missing())?;
    let name = file
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(missing)?
        .to_owned();
    let revision = download_identity(&metadata);
    let claims = json!({
        "version":1, "kind":tag, "filePath":file, "expiresAt":expires,
        "download":true, "fileName":name, "fileIdentity":revision,
    });
    Ok(AssetGrant {
        claims,
        name,
        source_path: Some(file),
        revision: Some(revision),
        dimensions: None,
    })
}

pub(super) fn download_identity(metadata: &std::fs::Metadata) -> String {
    let len = metadata.len();
    let modified = metadata
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|t| t.as_nanos())
        .unwrap_or_default();
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!("{}:{}:{len}:{modified}", metadata.dev(), metadata.ino())
    }
    #[cfg(not(unix))]
    {
        let created = metadata
            .created()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|t| t.as_nanos())
            .unwrap_or_default();
        format!("{created}:{len}:{modified}")
    }
}

fn asset_error(tag: &str, resource: &Value) -> Value {
    json!({"_tag":"Fail","error":{"_tag":tag,"resource":resource}})
}

fn defect(message: &str) -> Value {
    json!({"_tag":"Die","defect":message})
}

fn attachment_grant(
    paths: &ServerPaths,
    resource: &Value,
    mut expires: u64,
) -> Result<AssetGrant, Value> {
    let Some(id) = resource["attachmentId"].as_str().filter(|s| !s.is_empty()) else {
        return Err(defect("Missing key\n  at [\"resource\"][\"attachmentId\"]"));
    };
    let Some(path) = attachment_path(paths, id)
        .and_then(|file| file.canonicalize().ok())
        .filter(|file| allowed_file(paths, file))
    else {
        return Err(asset_error("AssetAttachmentNotFoundError", resource));
    };
    let ext = id_extension(id);
    let supplied = resource["mimeType"].as_str();
    let video = supplied
        .and_then(|s| s.split(';').next())
        .map(str::trim)
        .filter(|s| super::valid_mime(s) && s.to_ascii_lowercase().starts_with("video/"));
    let inline = ext
        .as_deref()
        .filter(|_| resource["disposition"] == "inline")
        .and_then(inline_mime);
    let mut claims = json!({"version":1,"kind":"attachment","attachmentId":id});
    if resource["disposition"] == "attachment"
        || (ext.is_some() && inline.is_none() && video.is_none())
    {
        claims["download"] = json!(true);
    }
    if let Some(name) = resource["fileName"].as_str() {
        claims["fileName"] = json!(name);
    }
    if let Some(mime) = inline.or(video).or(supplied) {
        claims["mimeType"] = json!(mime);
        if mime == "text/html" {
            const BUCKET: u64 = 30 * 60 * 1000;
            expires = expires.div_ceil(BUCKET) * BUCKET;
        }
    }
    if inline == Some("text/html") && resource["renderIntent"] == "mcp-app" {
        claims["renderIntent"] = json!("mcp-app");
    }
    claims["expiresAt"] = json!(expires);
    let name = resource["fileName"]
        .as_str()
        .unwrap_or_else(|| path.file_name().unwrap().to_str().unwrap_or(id));
    let dimensions = if ext.is_none() {
        image_dimensions(&path)
    } else {
        None
    };
    Ok(AssetGrant {
        claims,
        name: name.into(),
        dimensions,
        source_path: None,
        revision: None,
    })
}

pub(crate) fn is_draft_image(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .and_then(|e| inline_mime(&e.to_ascii_lowercase()))
        .is_some_and(|m| m.starts_with("image/"))
}

pub(super) fn workspace_image(
    paths: &ServerPaths,
    root: &Path,
    relative: &Path,
) -> Option<PathBuf> {
    let root = root.canonicalize().ok()?;
    let file = root.join(relative).canonicalize().ok()?;
    (file.starts_with(root) && allowed_file(paths, &file)).then_some(file)
}

pub(super) fn allowed_file(paths: &ServerPaths, file: &Path) -> bool {
    !crate::local_services::files::internal_path(file, paths) && file.is_file()
}

fn draft_image_grant(
    paths: &ServerPaths,
    resource: &Value,
    expires: u64,
) -> Result<AssetGrant, Value> {
    let cwd = crate::rpc::expand_user_path(resource["cwd"].as_str().unwrap_or(""));
    let relative = Path::new(resource["path"].as_str().unwrap_or(""));
    let Some(file) = workspace_image(paths, &cwd, relative) else {
        return Err(asset_error("AssetWorkspaceAssetNotFoundError", resource));
    };
    let Ok(root) = cwd.canonicalize() else {
        return Err(asset_error("AssetWorkspaceAssetNotFoundError", resource));
    };
    let claims = json!({"version":1,"kind":"workspace-file-exact","workspaceRoot":root,"relativePath":relative,"expiresAt":expires});
    Ok(AssetGrant {
        claims,
        name: relative
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("asset")
            .into(),
        dimensions: image_dimensions(&file),
        source_path: None,
        revision: None,
    })
}

#[cfg(test)]
mod download_tests {
    use super::*;
    use axum::http::{header, HeaderMap, Method, StatusCode};

    #[tokio::test]
    async fn a_video_download_is_an_attachment_while_a_player_can_request_inline() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = ServerPaths::from_base(tmp.path().join("app"));
        std::fs::create_dir_all(&paths.attachments).unwrap();
        let id = "thread-34b44439-86e3-49f3-b2e5-bf4e2a86e45b-mp4";
        std::fs::write(paths.attachments.join(format!("{id}.mp4")), b"video").unwrap();
        for (disposition, download) in [("attachment", true), ("inline", false)] {
            let grant = prepare(
                &paths,
                &json!({"resource": {
                    "_tag": "attachment", "attachmentId": id, "fileName": "clip.mp4",
                    "mimeType": "video/mp4", "disposition": disposition
                }}),
            )
            .unwrap();
            assert_eq!(grant.claims["download"] == true, download);
            let response = crate::asset_http::serve(
                &paths,
                &grant.claims,
                &grant.name,
                &Method::GET,
                &HeaderMap::new(),
            )
            .await;
            let header = response
                .headers()
                .get(header::CONTENT_DISPOSITION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            assert_eq!(header.starts_with("attachment"), download, "{header}");
        }
    }

    #[tokio::test]
    async fn attachments_use_safe_headers_and_reject_a_replaced_target() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = ServerPaths::from_base(tmp.path().join("app"));
        let file = tmp.path().join("page.html");
        std::fs::write(&file, "<p>file</p>").unwrap();
        for resource in [
            json!({"_tag":"draft-workspace-file","cwd":tmp.path(),"path":"page.html","disposition":"attachment"}),
            json!({"_tag":"media-file","path":file,"disposition":"attachment"}),
        ] {
            let grant = prepare(&paths, &json!({"resource":resource})).unwrap();
            assert_eq!(grant.name, "page.html");
            let response = crate::asset_http::serve(
                &paths,
                &grant.claims,
                &grant.name,
                &Method::GET,
                &HeaderMap::new(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "application/octet-stream"
            );
            assert_eq!(
                response.headers()[header::CONTENT_DISPOSITION],
                "attachment; filename=\"page.html\""
            );
            let bytes = axum::body::to_bytes(response.into_body(), 256)
                .await
                .unwrap();
            assert_eq!(&bytes[..], b"<p>file</p>");
        }
        let resource = json!({"_tag":"media-file","path":file,"disposition":"attachment"});
        let grant = prepare(&paths, &json!({"resource":resource})).unwrap();
        std::fs::write(&file, "replacement").unwrap();
        let response = crate::asset_http::serve(
            &paths,
            &grant.claims,
            &grant.name,
            &Method::GET,
            &HeaderMap::new(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn protected_databases_and_backups_cannot_be_granted_or_served_from_old_claims() {
        let home = tempfile::tempdir().unwrap();
        let mut paths = ServerPaths::from_base(home.path().join("app"))
            .with_database_dir(Some(home.path().join("database")));
        let live = home.path().join("custom-live");
        paths.live_backup_dir = Some(live.clone());
        for file in [
            paths.secrets.join("session-key"),
            paths.state_dir.join("state.sqlite"),
            paths.statev2_database(),
            paths.private_database(),
            paths.database_dir.join("statev2.sqlite-wal"),
            paths.database_dir.join("ferrum-private.sqlite-shm"),
            paths
                .database_backups()
                .join("statev2-before-migration-133-to-185.sqlite"),
            paths.state_dir.join("backups/live/statev2.sqlite"),
            live.join("statev2.sqlite.partial"),
            live.join("ferrum-private.sqlite"),
        ] {
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, b"internal").unwrap();
            for resource in [
                json!({"_tag":"media-file","path":file}),
                json!({"_tag":"media-file","path":file,"disposition":"attachment"}),
                json!({"_tag":"workspace-file","path":file}),
                json!({"_tag":"draft-workspace-file","cwd":file.parent(),"path":file.file_name().unwrap().to_str(),"disposition":"attachment"}),
            ] {
                assert!(prepare(&paths, &json!({"resource":resource})).is_err());
                let old = json!({"kind":resource["_tag"], "filePath":file});
                let result = crate::asset_http::serve(
                    &paths,
                    &old,
                    "asset",
                    &Method::GET,
                    &HeaderMap::new(),
                )
                .await;
                assert_eq!(result.status(), StatusCode::NOT_FOUND);
            }
        }
        // Names alone do not make a user's own project file or attachment private state.
        let project_database = home.path().join("statev2.sqlite");
        std::fs::write(&project_database, b"project").unwrap();
        let grant = prepare(&paths, &json!({"resource":{"_tag":"media-file","path":project_database,"disposition":"attachment"}})).unwrap();
        let result = crate::asset_http::serve(
            &paths,
            &grant.claims,
            &grant.name,
            &Method::GET,
            &HeaderMap::new(),
        )
        .await;
        assert_eq!(result.status(), StatusCode::OK);
        std::fs::create_dir_all(&paths.attachments).unwrap();
        let id = "thread-34b44439-86e3-49f3-b2e5-bf4e2a86e45b-sqlite";
        std::fs::write(paths.attachments.join(format!("{id}.sqlite")), b"attached").unwrap();
        let grant = prepare(
            &paths,
            &json!({"resource":{"_tag":"attachment","attachmentId":id,"disposition":"attachment"}}),
        )
        .unwrap();
        let result = crate::asset_http::serve(
            &paths,
            &grant.claims,
            &grant.name,
            &Method::GET,
            &HeaderMap::new(),
        )
        .await;
        assert_eq!(result.status(), StatusCode::OK);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_link_to_a_database_is_blocked_at_issue_and_after_a_valid_image_grant() {
        use std::os::unix::fs::symlink;
        let home = tempfile::tempdir().unwrap();
        let paths = ServerPaths::from_base(home.path().join("app"))
            .with_database_dir(Some(home.path().join("database")));
        std::fs::create_dir_all(&paths.database_dir).unwrap();
        std::fs::write(paths.private_database(), b"internal").unwrap();
        let image = home.path().join("image.gif");
        std::fs::write(&image, b"GIF89a\x01\x00\x02\x00").unwrap();
        let link = home.path().join("link.gif");
        symlink(&image, &link).unwrap();
        let media = json!({"resource":{"_tag":"media-file","path":link}});
        let draft =
            json!({"resource":{"_tag":"draft-workspace-file","cwd":home.path(),"path":"link.gif"}});
        let grants = [
            prepare(&paths, &media).unwrap(),
            prepare(&paths, &draft).unwrap(),
        ];
        assert_eq!(grants[1].dimensions.as_ref().unwrap()["height"], 2);
        for grant in &grants {
            let result = crate::asset_http::serve(
                &paths,
                &grant.claims,
                &grant.name,
                &Method::GET,
                &HeaderMap::new(),
            )
            .await;
            assert_eq!(result.status(), StatusCode::OK);
        }
        std::fs::remove_file(&link).unwrap();
        symlink(paths.private_database(), &link).unwrap();
        for grant in &grants {
            let result = crate::asset_http::serve(
                &paths,
                &grant.claims,
                &grant.name,
                &Method::GET,
                &HeaderMap::new(),
            )
            .await;
            assert_eq!(result.status(), StatusCode::NOT_FOUND);
        }
        assert!(prepare(&paths, &media).is_err());
        assert!(prepare(&paths, &draft).is_err());
    }

    #[test]
    fn download_requires_a_regular_file_and_respects_workspace_and_state_boundaries() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = ServerPaths::from_base(tmp.path().join("app"));
        let workspace = tmp.path().join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&paths.secrets).unwrap();
        let secret = paths.secrets.join("key");
        std::fs::write(&secret, "secret").unwrap();
        std::fs::write(tmp.path().join("other.txt"), "other").unwrap();
        for path in [
            Path::new("../other.txt"),
            workspace.as_path(),
            &secret,
            Path::new("absent"),
        ] {
            let resource = json!({"_tag":"draft-workspace-file","cwd":workspace,"path":path,"disposition":"attachment"});
            assert_eq!(
                prepare(&paths, &json!({"resource": resource}))
                    .err()
                    .unwrap()["error"]["_tag"],
                "AssetWorkspaceAssetNotFoundError"
            );
        }
        let inline = json!({"resource":{"_tag":"media-file","path":tmp.path().join("other.txt")}});
        assert!(prepare(&paths, &inline).unwrap().claims["download"].is_null());
    }
}

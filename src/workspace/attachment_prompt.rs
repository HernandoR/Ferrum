//! A turn's message attachments as the provider sees them, as the
//! reference's `attachmentPrompt` writes them: the text names each
//! attachment's saved file, and a supported image also goes as an image the
//! model can read. Shared by every workspace that runs provider turns.
use base64::Engine;
use serde_json::Value;
use std::io::Read;

/// The provider image budget is separate from the direct file upload limit.
pub(crate) const MAX_IMAGE_BYTES: u64 = 10 * 1024 * 1024;

/// `PROVIDER_SEND_TURN_SUPPORTED_IMAGE_MIME_TYPES`.
const NATIVE_IMAGE_TYPES: [&str; 4] = ["image/gif", "image/jpeg", "image/png", "image/webp"];

/// `isProviderNativeImageAttachment`.
pub fn is_native_image(attachment: &Value) -> bool {
    attachment["type"] == "image"
        && NATIVE_IMAGE_TYPES.contains(
            &attachment["mimeType"]
                .as_str()
                .unwrap_or_default()
                .to_ascii_lowercase()
                .as_str(),
        )
}

/// `providerMessageTextWithAttachmentPaths`: `text`, then a line naming
/// each attachment's saved file (and its extracted text, when a `.txt`
/// sidecar holds it).
pub fn text_with_paths(text: &str, attachments: &[Value]) -> String {
    let mut out = text.to_owned();
    for attachment in attachments {
        let kind = attachment["type"].as_str().unwrap_or_default();
        let name = attachment["name"].as_str().unwrap_or_default();
        let context = match attachment["path"].as_str() {
            None => format!(
                "[Attached {kind} \"{name}\" is unavailable: could not resolve a saved path for attachment '{}'.]",
                attachment["id"].as_str().unwrap_or_default()
            ),
            Some(path) => {
                let sidecar = format!("{path}.txt");
                let extracted = if std::path::Path::new(&sidecar).is_file() {
                    format!(" (text extracted to: {sidecar})")
                } else {
                    String::new()
                };
                format!("[Attached {kind} \"{name}\" is saved at: {path}{extracted}]")
            }
        };
        out = if out.is_empty() {
            context
        } else {
            format!("{out}\n\n{context}")
        };
    }
    out
}

/// The base64 bytes of `attachment`'s saved file, or the reference's
/// failure (`Failed to read attachment '<id>'.`).
pub fn image_base64(attachment: &Value) -> Result<String, String> {
    let id = attachment["id"].as_str().unwrap_or_default();
    let path = attachment["path"]
        .as_str()
        .ok_or_else(|| format!("Invalid attachment id '{id}'"))?;
    let failed = || format!("Failed to read attachment '{id}'.");
    if !is_native_image(attachment) {
        return Err(failed());
    }
    let file = std::fs::File::open(path).map_err(|_| failed())?;
    let metadata = file.metadata().map_err(|_| failed())?;
    if !metadata.is_file() || metadata.len() > MAX_IMAGE_BYTES {
        return Err(failed());
    }
    // The file can grow after metadata is checked. Never buffer an unbounded attachment.
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_IMAGE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| failed())?;
    if bytes.len() as u64 > MAX_IMAGE_BYTES {
        return Err(failed());
    }
    Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn inline_images_require_the_right_type_and_an_actual_size_within_the_budget() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"abc").unwrap();
        let mut attachment = json!({
            "id": "one", "type": "image", "mimeType": "image/png",
            "sizeBytes": 3, "path": file.path()
        });
        assert_eq!(image_base64(&attachment).unwrap(), "YWJj");
        attachment["type"] = json!("file");
        assert!(image_base64(&attachment).is_err());
        attachment["type"] = json!("image");
        attachment["mimeType"] = json!("image/tiff");
        assert!(image_base64(&attachment).is_err());
        attachment["mimeType"] = json!("image/png");
        file.as_file().set_len(MAX_IMAGE_BYTES + 1).unwrap();
        assert!(image_base64(&attachment).is_err());
    }

    #[test]
    fn each_attachment_is_named_after_the_text() {
        let attachments = [
            json!({"type": "image", "id": "a", "name": "shot.png", "mimeType": "image/png", "path": "/x/a.png"}),
            json!({"type": "file", "id": "b", "name": "notes.md", "mimeType": "text/markdown", "path": null}),
        ];
        assert_eq!(
            text_with_paths("Look", &attachments),
            "Look\n\n[Attached image \"shot.png\" is saved at: /x/a.png]\n\n[Attached file \"notes.md\" is unavailable: could not resolve a saved path for attachment 'b'.]"
        );
        assert_eq!(
            text_with_paths("", &attachments[..1]),
            "[Attached image \"shot.png\" is saved at: /x/a.png]"
        );
        assert!(is_native_image(&attachments[0]));
        assert!(!is_native_image(
            &json!({"type": "image", "mimeType": "image/svg+xml"})
        ));
    }
}

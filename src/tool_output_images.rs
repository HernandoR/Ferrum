//! `stripUnservedToolOutputImageBytes` (`toolOutputImageBytes.ts`): strips unserved base64
//! image payloads from `dynamic_tool` turn items before persistence while keeping size-limited
//! raster image blocks that the UI serves (unless `viewedImagePath` previews the image file
//! directly). Migration 133 applies it to the turn items and events a home stored before, so it
//! follows the reference's JavaScript exactly: lengths in UTF-16 units, key order kept.
use crate::workspace::provider::ProviderItem;
use serde_json::{json, Value};

const IMAGE_MIME_KEYS: [&str; 4] = ["mimeType", "mime_type", "media_type", "type"];
const IMAGE_BODY_KEYS: [&str; 3] = ["data", "blob", "base64"];
const MAX_DEPTH: usize = 32;
const MIN_BODY_LENGTH: usize = 64;
const MAX_TOOL_OUTPUT_IMAGES: usize = 8;
const PROVIDER_SEND_TURN_MAX_IMAGE_BYTES: usize = 10 * 1024 * 1024;
const MAX_TOOL_OUTPUT_IMAGE_BASE64_LENGTH: usize =
    PROVIDER_SEND_TURN_MAX_IMAGE_BYTES.div_ceil(3) * 4;

const WORKSPACE_IMAGE_PREVIEW_EXTENSIONS: [&str; 13] = [
    ".avif", ".bmp", ".gif", ".ico", ".heic", ".heif", ".jpeg", ".jpg", ".png", ".svg", ".tif",
    ".tiff", ".webp",
];

fn is_supported_raster_mime(mime: &str) -> bool {
    matches!(
        mime.to_ascii_lowercase().as_str(),
        "image/gif" | "image/jpeg" | "image/png" | "image/webp"
    )
}

/// A string's JavaScript `length`.
fn js_length(text: &str) -> usize {
    text.encode_utf16().count()
}

/// `String.prototype.trim`: JavaScript's white space and line terminators, which are not
/// Rust's (U+FEFF is one, U+0085 is not).
fn js_trim(text: &str) -> &str {
    text.trim_matches(|c: char| {
        matches!(
            c,
            '\u{9}'..='\u{d}'
                | ' '
                | '\u{a0}'
                | '\u{1680}'
                | '\u{2000}'..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{feff}'
        )
    })
}

/// `viewedImagePreviewPath`.
fn viewed_image_preview_path(path: Option<&Value>) -> Option<&str> {
    let trimmed = js_trim(path.and_then(Value::as_str)?);
    if js_length(trimmed) > 4096 || trimmed.contains(['\r', '\n']) {
        return None;
    }
    if has_non_file_scheme(trimmed) {
        return None;
    }
    let lower = trimmed.to_lowercase();
    WORKSPACE_IMAGE_PREVIEW_EXTENSIONS
        .iter()
        .any(|ext| lower.ends_with(ext))
        .then_some(trimmed)
}

/// `/^(?!file:)[a-z][a-z\d+.-]+:\/\//i`: a scheme of two or more characters, other than `file`.
fn has_non_file_scheme(text: &str) -> bool {
    let Some((scheme, _)) = text.split_once("://") else {
        return false;
    };
    let mut chars = scheme.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_alphabetic() || scheme.len() < 2 {
        return false;
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-')) {
        return false;
    }
    !scheme.eq_ignore_ascii_case("file")
}

/// `readToolOutputImage`: returns `Some(data)` when `block` is a served raster image block.
fn read_tool_output_image(block: &Value) -> Option<Option<&str>> {
    let obj = block.as_object()?;
    if obj.get("type").and_then(Value::as_str) != Some("image") {
        return None;
    }
    let source = obj.get("source").and_then(Value::as_object);
    if let Some(source) = source {
        if source.get("type").and_then(Value::as_str) != Some("base64") {
            return None;
        }
    }
    let mime = match source {
        None => obj.get("mimeType").and_then(Value::as_str)?,
        Some(source) => source.get("media_type").and_then(Value::as_str)?,
    };
    if !is_supported_raster_mime(mime) {
        return None;
    }
    let data = match source {
        None => obj.get("data").and_then(Value::as_str),
        Some(source) => source.get("data").and_then(Value::as_str),
    };
    Some(data)
}

/// Indices of top-level blocks in `output` (or `output.content`, or `output` itself) that
/// `toolOutputImageBlocks` serves and whose base64 fits `MAX_TOOL_OUTPUT_IMAGE_BASE64_LENGTH`.
enum ServedTarget {
    None,
    Root,
    Array(Vec<usize>),
    ContentArray(Vec<usize>),
}

impl ServedTarget {
    fn from_output(output: &Value, preview_blocks_serving: bool) -> Self {
        if preview_blocks_serving {
            return Self::None;
        }
        let collect = |blocks: &[Value]| -> Vec<usize> {
            let mut served_count = 0;
            let mut kept = Vec::new();
            for (index, block) in blocks.iter().enumerate() {
                if let Some(data) = read_tool_output_image(block) {
                    served_count += 1;
                    if data.is_none_or(|d| js_length(d) <= MAX_TOOL_OUTPUT_IMAGE_BASE64_LENGTH) {
                        kept.push(index);
                    }
                    if served_count == MAX_TOOL_OUTPUT_IMAGES {
                        break;
                    }
                }
            }
            kept
        };
        if let Some(arr) = output.as_array() {
            Self::Array(collect(arr))
        } else if let Some(arr) = output.get("content").and_then(Value::as_array) {
            Self::ContentArray(collect(arr))
        } else if let Some(data) = read_tool_output_image(output) {
            if data.is_none_or(|d| js_length(d) <= MAX_TOOL_OUTPUT_IMAGE_BASE64_LENGTH) {
                Self::Root
            } else {
                Self::None
            }
        } else {
            Self::None
        }
    }
}

fn has_image_mime(record: &serde_json::Map<String, Value>) -> bool {
    IMAGE_MIME_KEYS.iter().any(|key| {
        record
            .get(*key)
            .and_then(Value::as_str)
            .is_some_and(|mime| mime.to_ascii_lowercase().starts_with("image/"))
    })
}

fn is_image_body(record: &serde_json::Map<String, Value>, key: Option<&str>) -> bool {
    if record.get("type").and_then(Value::as_str) == Some("image") || key == Some("image") {
        return true;
    }
    if !has_image_mime(record) {
        return false;
    }
    match record.get("type") {
        None => true,
        Some(Value::String(t)) => t == "base64" || t.to_ascii_lowercase().starts_with("image/"),
        _ => false,
    }
}

fn is_base64_body(value: &Value) -> Option<&str> {
    let text = value.as_str()?;
    if text.len() < MIN_BODY_LENGTH {
        return None;
    }
    let bytes = text.as_bytes();
    let pad = bytes.iter().rev().take_while(|&&b| b == b'=').count();
    if pad > 2 {
        return None;
    }
    let body = &bytes[..bytes.len() - pad];
    if body.is_empty()
        || !body
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'_' | b'-'))
    {
        return None;
    }
    Some(text)
}

fn base64_decoded_length(encoded: &str) -> usize {
    let length = encoded.trim_end_matches('=').len();
    (length * 3) / 4
}

/// Removes the base64 image bodies under `value`, as the reference's `strip`. True when it
/// removed one.
fn strip_value(value: &mut Value, key: Option<&str>, depth: usize) -> bool {
    if depth > MAX_DEPTH {
        return false;
    }
    match value {
        Value::Array(items) => {
            let mut changed = false;
            for item in items.iter_mut() {
                changed |= strip_value(item, None, depth + 1);
            }
            changed
        }
        Value::Object(map) => strip_record(map, key, depth, |_| None),
        _ => false,
    }
}

/// [`strip_value`] for one record. `entry` may handle an entry itself (the served content
/// blocks), returning whether it changed it.
fn strip_record(
    map: &mut serde_json::Map<String, Value>,
    key: Option<&str>,
    depth: usize,
    mut entry: impl FnMut(&mut serde_json::Map<String, Value>) -> Option<bool>,
) -> bool {
    let image_body = is_image_body(map, key);
    let mut changed = false;
    let mut removed_len: Option<usize> = None;
    let keys: Vec<String> = map.keys().cloned().collect();
    for entry_key in keys {
        if entry_key == "content" {
            if let Some(content_changed) = entry(map) {
                changed |= content_changed;
                continue;
            }
        }
        if image_body && IMAGE_BODY_KEYS.contains(&entry_key.as_str()) {
            if let Some(encoded) = map.get(&entry_key).and_then(is_base64_body) {
                removed_len = Some(base64_decoded_length(encoded));
                // `delete` keeps the other keys in their order.
                map.shift_remove(&entry_key);
                changed = true;
                continue;
            }
        }
        if let Some(value) = map.get_mut(&entry_key) {
            changed |= strip_value(value, Some(&entry_key), depth + 1);
        }
    }
    if let Some(size_bytes) = removed_len {
        map.insert("sizeBytes".into(), json!(size_bytes));
    }
    changed
}

/// Strips unserved base64 image payloads from a `dynamic_tool` `ProviderItem` in place.
pub(crate) fn strip_unserved_provider_item(item: &mut ProviderItem) {
    if item.kind != "dynamic_tool" {
        return;
    }
    let preview_blocks = viewed_image_preview_path(item.fields.get("viewedImagePath")).is_some();
    let Some(output) = item.fields.get_mut("output") else {
        return;
    };
    if !matches!(output, Value::Object(_) | Value::Array(_)) {
        return;
    }
    strip_output(output, preview_blocks);
}

/// `stripUnservedToolOutputImageBytes` on a stored turn item (an `OrchestrationV2TurnItem`'s
/// JSON). True when it changed the item.
pub(crate) fn strip_unserved_turn_item(item: &mut Value) -> bool {
    let Some(item) = item.as_object_mut() else {
        return false;
    };
    if item.get("type").and_then(Value::as_str) != Some("dynamic_tool") {
        return false;
    }
    let preview_blocks = viewed_image_preview_path(item.get("viewedImagePath")).is_some();
    match item.get_mut("output") {
        Some(output @ (Value::Object(_) | Value::Array(_))) => strip_output(output, preview_blocks),
        _ => false,
    }
}

fn strip_output(output: &mut Value, preview_blocks_serving: bool) -> bool {
    let served = ServedTarget::from_output(output, preview_blocks_serving);
    let strip_unserved = |blocks: &mut Vec<Value>, kept: &[usize], depth: usize| {
        let mut changed = false;
        for (index, block) in blocks.iter_mut().enumerate() {
            if !kept.contains(&index) {
                changed |= strip_value(block, None, depth);
            }
        }
        changed
    };
    match (served, output) {
        (ServedTarget::Root, _) => false,
        (ServedTarget::Array(kept), Value::Array(blocks)) => strip_unserved(blocks, &kept, 1),
        (ServedTarget::ContentArray(kept), Value::Object(map)) => {
            strip_record(map, None, 0, |map| match map.get_mut("content") {
                Some(Value::Array(blocks)) => Some(strip_unserved(blocks, &kept, 2)),
                _ => None,
            })
        }
        (_, output) => strip_value(output, None, 0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;

    fn b64(len: usize, fill: u8) -> String {
        base64::engine::general_purpose::STANDARD.encode(vec![fill; len])
    }

    fn tool_item(output: Value, viewed_image_path: Option<&str>) -> ProviderItem {
        let mut item = ProviderItem::new("turn-item:tool", "dynamic_tool", "completed")
            .with("toolName", "Read")
            .with("output", output);
        if let Some(path) = viewed_image_path {
            item = item.with("viewedImagePath", path);
        }
        item
    }

    #[test]
    fn replaces_claude_structured_read_base64_with_size_bytes() {
        let png = b64(3_000, 7);
        let mut item = tool_item(
            json!({
                "type": "image",
                "file": {
                    "base64": png,
                    "type": "image/png",
                    "originalSize": 3_000,
                    "dimensions": {"originalWidth": 180, "originalHeight": 180}
                }
            }),
            None,
        );
        strip_unserved_provider_item(&mut item);
        assert_eq!(
            item.fields["output"],
            json!({
                "type": "image",
                "file": {
                    "type": "image/png",
                    "originalSize": 3_000,
                    "dimensions": {"originalWidth": 180, "originalHeight": 180},
                    "sizeBytes": 3_000
                }
            })
        );
    }

    #[test]
    fn keeps_served_tool_output_image_blocks() {
        let png = b64(3_000, 7);
        let padded = b64(3_001, 9);
        let original = json!({
            "content": [
                {"type": "text", "text": "captured"},
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": png}},
                {"type": "image", "data": padded, "mimeType": "image/jpeg"}
            ]
        });
        let mut item = tool_item(original.clone(), None);
        strip_unserved_provider_item(&mut item);
        assert_eq!(item.fields["output"], original);
    }

    #[test]
    fn strips_all_images_when_viewed_image_path_is_previewable() {
        let png = b64(3_000, 7);
        let padded = b64(3_001, 9);
        let mut item = tool_item(
            json!({
                "content": [
                    {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": png}}
                ],
                "structuredContent": {
                    "type": "image",
                    "file": {"base64": padded, "type": "image/png", "originalSize": 3_001}
                }
            }),
            Some("/repo/shot.png"),
        );
        strip_unserved_provider_item(&mut item);
        assert_eq!(
            item.fields["output"],
            json!({
                "content": [
                    {"type": "image", "source": {"type": "base64", "media_type": "image/png", "sizeBytes": 3_000}}
                ],
                "structuredContent": {
                    "type": "image",
                    "file": {"type": "image/png", "originalSize": 3_001, "sizeBytes": 3_001}
                }
            })
        );
    }

    #[test]
    fn keeps_served_images_when_viewed_image_path_is_non_image() {
        let png = b64(3_000, 7);
        let original =
            json!({"content": [{"type": "image", "data": png, "mimeType": "image/png"}]});
        let mut item = tool_item(original.clone(), Some("/repo/notes.txt"));
        strip_unserved_provider_item(&mut item);
        assert_eq!(item.fields["output"], original);
    }

    #[test]
    fn keeps_non_base64_and_non_image_fields() {
        let png = b64(3_000, 7);
        let original = json!({
            "nested": {
                "byId": {"type": "image", "data": "asset-id-42"},
                "svg": {"mimeType": "image/svg+xml", "data": format!("<svg xmlns='http://www.w3.org/2000/svg'>{}</svg>", "<circle r='4'/>".repeat(8))},
                "dataUrl": {"type": "image", "data": format!("data:image/png;base64,{png}")},
                "remote": {"type": "image", "source": {"type": "url", "url": "https://example.test/shot.png"}},
                "tiny": {"type": "image", "data": "AA==", "mimeType": "image/png"},
                "notImage": {"mimeType": "application/pdf", "data": png}
            }
        });
        let mut item = tool_item(original.clone(), None);
        strip_unserved_provider_item(&mut item);
        assert_eq!(item.fields["output"], original);
    }
}

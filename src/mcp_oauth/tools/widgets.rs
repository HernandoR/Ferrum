//! MCP flattens the widget unions in tools/list. Restore the per-kind
//! constraints before writing content that a native client will decode.
use super::*;

fn text(v: &mut Value, key: &str, max: usize) -> Option<()> {
    let s = crate::settings::schema::trim(v.get(key)?.as_str()?);
    if s.is_empty() || s.encode_utf16().count() > max {
        return None;
    }
    v[key] = json!(s);
    Some(())
}
fn integer(v: &Value) -> bool {
    v.as_i64()
        .is_some_and(|i| i.unsigned_abs() <= 9_007_199_254_740_991)
}
fn element(v: &mut Value, row: bool) -> Option<()> {
    let kind = v["type"].as_str()?.to_owned();
    if row && !matches!(kind.as_str(), "text" | "gauge" | "button") {
        return None;
    }
    if let Some(tone) = v.get("tone") {
        if !matches!(
            tone.as_str()?,
            "primary" | "secondary" | "accent" | "success" | "warning" | "danger"
        ) {
            return None;
        }
    }
    match kind.as_str() {
        "text" => {
            text(v, "text", 200)?;
            if let Some(style) = v.get("style") {
                if !matches!(style.as_str()?, "title" | "body" | "caption" | "metric") {
                    return None;
                }
            }
        }
        "gauge" => {
            text(v, "label", 200)?;
            if !(0.0..=1.0).contains(&v["value"].as_f64()?) {
                return None;
            }
            if v.get("valueText").is_some() {
                text(v, "valueText", 200)?;
            }
        }
        "counter" => {
            text(v, "label", 200)?;
            if !integer(&v["value"])
                || v.get("step")
                    .is_some_and(|s| !integer(s) || s.as_u64().unwrap_or_default() == 0)
            {
                return None;
            }
        }
        "button" => {
            text(v, "label", 40)?;
            let action = &mut v["action"];
            match action["type"].as_str()? {
                "url" => {
                    let url = action["url"].as_str()?;
                    if url.strip_prefix("https://")?.is_empty()
                        || url.chars().any(char::is_whitespace)
                        || url.encode_utf16().count() > 2000
                    {
                        return None;
                    }
                }
                "prompt" => text(action, "text", 200)?,
                "runTask" => text(action, "scheduledTaskId", usize::MAX)?,
                _ => return None,
            }
        }
        "list" => {
            if v.get("toggleable").is_some_and(|b| !b.is_boolean()) {
                return None;
            }
            let items = v["items"].as_array_mut()?;
            if items.len() > 8 {
                return None;
            }
            for item in items {
                text(item, "text", 200)?;
                if item.get("detail").is_some() {
                    text(item, "detail", 200)?;
                }
                if item.get("done").is_some_and(|b| !b.is_boolean()) {
                    return None;
                }
            }
        }
        "row" => {
            let items = v["items"].as_array_mut()?;
            if !(1..=4).contains(&items.len()) {
                return None;
            }
            for item in items {
                element(item, true)?;
            }
        }
        _ => return None,
    }
    Some(())
}
pub(super) fn decode(name: &str, args: &Value) -> Result<Value, Refusal> {
    let mut v = args.clone();
    if name == "t3_widget_delete" || v.get("id").is_some() {
        text(&mut v, "id", usize::MAX).ok_or_else(invalid_arguments)?;
    }
    if name == "t3_widget_set" {
        text(&mut v, "title", 60).ok_or_else(invalid_arguments)?;
        let elements = v["elements"].as_array_mut().ok_or_else(invalid_arguments)?;
        if !(1..=12).contains(&elements.len()) {
            return Err(invalid_arguments());
        }
        for item in elements {
            element(item, false).ok_or_else(invalid_arguments)?;
        }
    }
    Ok(v)
}

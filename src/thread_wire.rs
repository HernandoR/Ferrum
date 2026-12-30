//! Optional wire encodings for local and linked thread subscriptions. Never
//! shorten the underlying projection: getTurnItem still needs its full body.
use regex::Regex;
use serde_json::{json, Value};
use std::sync::LazyLock;
use unicode_segmentation::UnicodeSegmentation;

fn preview(text: &str, limit: usize) -> String {
    let mut line = String::new();
    let mut space = false;
    let mut units = 0;
    for ch in text.chars() {
        if ch.is_whitespace() || ch == '\u{feff}' {
            space = !line.is_empty();
            continue;
        }
        if space {
            line.push(' ');
            units += 1;
            space = false;
        }
        line.push(ch);
        units += ch.len_utf16();
        if units > limit {
            let mut used = 0;
            let end = line
                .grapheme_indices(true)
                .find(|(_, g)| {
                    used += g.encode_utf16().count();
                    used >= limit
                })
                .expect("preview overflow")
                .0;
            return format!("{}…", line[..end].trim_end());
        }
    }
    line
}

fn reasoning(text: &str) -> String {
    static HEADING: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^\s*(\*\*[^*\r\n]+\*\*)[ \t]*\r?\n").unwrap());
    if let Some(c) = HEADING.captures(text) {
        let heading = &c[1];
        let len = heading.encode_utf16().count();
        if len <= 200 {
            let rest = &text[c.get(0).unwrap().end()..];
            if len >= 199 || rest.trim().is_empty() {
                return heading.to_owned();
            }
            return format!("{heading}\n{}", preview(rest, 199 - len));
        }
    }
    preview(text, 200)
}

fn settled(v: &Value) -> bool {
    matches!(
        v["status"].as_str(),
        Some("completed" | "failed" | "cancelled" | "interrupted")
    )
}

fn subagent(v: &mut Value) {
    if !settled(v) {
        return;
    }
    let present = |key: &str| v[key].as_str().is_some_and(|s| !s.trim().is_empty());
    let prompt = v["prompt"].as_str().unwrap_or_default();
    if !prompt.is_empty() && present("title") && (present("result") || present("progress")) {
        v["prompt"] = json!("");
        v["promptOmitted"] = json!(true);
    } else if prompt.encode_utf16().count() > 280 {
        v["prompt"] = json!(preview(prompt, 280));
        v["promptOmitted"] = json!(true);
    }
    if v["status"] != "failed" {
        if let Some(result) = v["result"]
            .as_str()
            .filter(|s| s.encode_utf16().count() > 320)
        {
            static LINK: LazyLock<Regex> = LazyLock::new(|| {
                Regex::new(r"!?\[([^\]]+)\]\((?:\\.|[^\\()]|\((?:\\.|[^\\()])*\))*\)").unwrap()
            });
            v["result"] = json!(preview(&LINK.replace_all(result, "$1"), 320));
            v["resultOmitted"] = json!(true);
        }
    }
}

fn compact(item: &mut Value) {
    match item["type"].as_str() {
        Some("reasoning") if settled(item) && item["streaming"] != true => {
            if let Some(text) = item["text"]
                .as_str()
                .filter(|s| s.encode_utf16().count() > 240)
            {
                let short = reasoning(text);
                if !short.is_empty() {
                    item["textOmitted"] = json!(true);
                }
                item["text"] = json!(short);
            }
        }
        Some("subagent") => subagent(item),
        Some("checkpoint") => {
            if let Some(files) = item["files"].as_array().filter(|f| !f.is_empty()) {
                if item["filesTotal"].is_null() {
                    let sum = |key: &str| files.iter().filter_map(|f| f[key].as_u64()).sum::<u64>();
                    item["filesTotal"] = json!({"count":files.len(),"additions":sum("additions"),"deletions":sum("deletions")});
                }
                item["files"] = json!([]);
                item["filesOmitted"] = json!(true);
            }
        }
        _ => {}
    }
}

pub(crate) fn compact_projection(p: &mut Value) {
    if let Some(items) = p["turnItems"].as_array_mut() {
        items.iter_mut().for_each(compact);
    }
    if let Some(rows) = p["visibleTurnItems"].as_array_mut() {
        for row in rows {
            compact(&mut row["item"]);
        }
    }
    if let Some(agents) = p["subagents"].as_array_mut() {
        agents.iter_mut().for_each(subagent);
    }
}

// The subscription cursor survives a Workers wake-up. Keep at most 32
// streaming records per target, in last-update order, as in ThreadStream.
fn remember(memory: &mut Value, target: &str, v: &Value) {
    let Some(id) = v["id"].as_str() else { return };
    let keep = match target {
        "message" => v["streaming"] == true,
        "plan" => {
            v["kind"] == "proposed_plan" && matches!(v["status"].as_str(), Some("draft" | "active"))
        }
        _ => {
            v["streaming"] == true
                && v["status"] == "running"
                && matches!(
                    v["type"].as_str(),
                    Some("reasoning" | "proposed_plan" | "assistant_message")
                )
                && v["textOmitted"] != true
        }
    };
    if memory[target].is_null() {
        memory[target] = json!({});
    }
    let records = memory[target].as_object_mut().expect("record map");
    records.shift_remove(id);
    if keep {
        records.insert(id.to_owned(), v.clone());
        if records.len() > 32 {
            let oldest = records.keys().next().unwrap().clone();
            records.shift_remove(&oldest);
        }
    }
}

pub(crate) fn seed(snapshot: &Value) -> Value {
    let p = &snapshot["projection"];
    let mut memory = json!({});
    for (key, target) in [
        ("messages", "message"),
        ("plans", "plan"),
        ("turnItems", "turn-item"),
        ("visibleTurnItems", "turn-item"),
    ] {
        for row in p[key].as_array().into_iter().flatten() {
            let v = if key == "visibleTurnItems" {
                if snapshot["turnItemsOmitLocalVisible"] != true
                    || (row["visibility"] != "local" && row["sourceThreadId"] != p["thread"]["id"])
                {
                    continue;
                }
                &row["item"]
            } else {
                row
            };
            if v["type"] == "assistant_message"
                && v["streaming"] == true
                && v["textOmitted"] == true
            {
                if let Some(message) = p["messages"]
                    .as_array()
                    .and_then(|ms| ms.iter().find(|m| m["id"] == v["messageId"]))
                {
                    let mut restored = v.clone();
                    restored
                        .as_object_mut()
                        .unwrap()
                        .shift_remove("textOmitted");
                    restored["text"] = message["text"].clone();
                    remember(&mut memory, target, &restored);
                }
            } else {
                remember(&mut memory, target, v);
            }
        }
    }
    memory
}

fn delta(previous: &Value, item: &Value, target: &str) -> Option<Value> {
    let event = &item["event"];
    let v = &event["payload"];
    let old = previous.as_object()?;
    let new = v.as_object()?;
    let ignored: &[&str] = match target {
        "message" => &["text", "updatedAt", "streaming"],
        "plan" => &["markdown"],
        _ => {
            if v["streaming"] == true {
                if v["status"] != "running" || v["completedAt"] != previous["completedAt"] {
                    return None;
                }
            } else if v["status"] != "completed"
                || v["completedAt"].is_null()
                || v["completedAt"] != v["updatedAt"]
            {
                return None;
            }
            let field = if v["type"] == "proposed_plan" {
                "markdown"
            } else {
                "text"
            };
            &[field, "updatedAt", "streaming", "status", "completedAt"]
        }
    };
    if old
        .iter()
        .any(|(k, x)| !ignored.contains(&k.as_str()) && new.get(k) != Some(x))
        || new
            .keys()
            .any(|k| !ignored.contains(&k.as_str()) && !old.contains_key(k))
    {
        return None;
    }
    let prefix = previous[ignored[0]].as_str()?;
    let chunk = v[ignored[0]].as_str()?.strip_prefix(prefix)?;
    let mut out = json!({"kind":"text-delta","sequence":item["sequence"],"target":target,"id":v["id"],
        "chunk":chunk,"offset":prefix.encode_utf16().count(),"occurredAt":event["occurredAt"]});
    if target != "plan" {
        if v["updatedAt"] != event["occurredAt"] {
            out["updatedAt"] = v["updatedAt"].clone();
        }
        if v["streaming"] == false {
            out["done"] = json!(true);
        }
    }
    Some(out)
}

fn merge_mirror(first: &mut Value, next: &Value, payload: &Value) -> bool {
    let link = match (first["target"].as_str(), payload["type"].as_str()) {
        (Some("message"), Some("assistant_message")) => "messageId",
        (Some("plan"), Some("proposed_plan")) => "planId",
        _ => return false,
    };
    if first["kind"] != "text-delta"
        || first["id"] != payload[link]
        || first["sequence"].as_u64() > next["sequence"].as_u64()
        || ["chunk", "offset", "done"]
            .iter()
            .any(|k| first[*k] != next[*k])
    {
        return false;
    }
    let at = next["occurredAt"].clone();
    let updated = if link == "messageId" {
        first
            .get("updatedAt")
            .unwrap_or(&first["occurredAt"])
            .clone()
    } else {
        at.clone()
    };
    let mirror = next.get("updatedAt").unwrap_or(&at);
    first.as_object_mut().unwrap().shift_remove("updatedAt");
    if updated != at {
        first["updatedAt"] = updated.clone();
    }
    if *mirror != updated {
        first["mirrorUpdatedAt"] = mirror.clone();
    }
    first["occurredAt"] = at;
    first["sequence"] = next["sequence"].clone();
    first["mirrorItemId"] = payload["id"].clone();
    true
}

pub(crate) fn encode(items: &[Value], cursor: &mut Value, options: &Value) -> Vec<Value> {
    let deltas = options["acceptTextDeltas"] == true;
    let compact_bodies = options["acceptCompactItemBodies"] == true;
    if !deltas && !compact_bodies {
        return items.to_vec();
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let event = &item["event"];
        let v = &event["payload"];
        let kind = event["type"].as_str().unwrap_or_default();
        if deltas {
            let memory = &mut cursor["text"];
            let target = match kind {
                "message.updated" => Some("message"),
                "turn-item.updated" => Some("turn-item"),
                "plan.updated" => Some("plan"),
                "thread.deleted" => {
                    *memory = json!({});
                    None
                }
                _ => None,
            };
            if let Some(target) = target {
                let change = delta(
                    &memory[target][v["id"].as_str().unwrap_or_default()],
                    item,
                    target,
                );
                remember(memory, target, v);
                if let Some(change) = change {
                    // A mirrored turn item immediately follows its message or plan.
                    if target == "turn-item"
                        && out
                            .last_mut()
                            .is_some_and(|first| merge_mirror(first, &change, v))
                    {
                        continue;
                    }
                    out.push(change);
                    continue;
                }
            }
        }
        let mut full = item.clone();
        if compact_bodies {
            match kind {
                "turn-item.updated" => compact(&mut full["event"]["payload"]),
                "subagent.updated" => subagent(&mut full["event"]["payload"]),
                _ => {}
            }
        }
        out.push(full);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deltas_restore_mirrors_and_measure_utf16_offsets() {
        let mut message = json!({"id":"m","text":"🦀","streaming":true,"updatedAt":"a"});
        let mut turn = json!({"type":"assistant_message","id":"i","messageId":"m","text":"","textOmitted":true,"streaming":true,"status":"running","updatedAt":"a"});
        let mut cursor =
            json!({"text":seed(&json!({"projection":{"messages":[message],"turnItems":[turn]}}))});
        turn.as_object_mut().unwrap().shift_remove("textOmitted");
        for v in [&mut turn, &mut message] {
            v["text"] = json!("🦀s");
            v["updatedAt"] = json!("b");
        }
        let items = [
            json!({"sequence":1,"event":{"type":"message.updated","payload":message,"occurredAt":"b"}}),
            json!({"sequence":2,"event":{"type":"turn-item.updated","payload":turn,"occurredAt":"b"}}),
        ];
        let opts = json!({"acceptTextDeltas":true});
        assert_eq!(
            encode(&items, &mut cursor, &opts),
            vec![
                json!({"kind":"text-delta","target":"message","id":"m","offset":2,"chunk":"s","sequence":2,"occurredAt":"b","mirrorItemId":"i"})
            ]
        );
        let mut edit = items[0].clone();
        edit["event"]["payload"]["text"] = json!("replacement");
        assert_eq!(encode(&[edit.clone()], &mut cursor, &opts), vec![edit]);
    }

    #[test]
    fn compact_settled_bodies_keep_diagnostics_and_file_totals() {
        let mut p = json!({"turnItems":[{"type":"checkpoint","files":[{"additions":4,"deletions":2}]}],
            "subagents":[{"title":"title","prompt":"details","status":"failed","result":"x".repeat(400)}]});
        compact_projection(&mut p);
        assert_eq!(
            p["turnItems"][0]["filesTotal"],
            json!({"count":1,"additions":4,"deletions":2})
        );
        assert_eq!(p["subagents"][0]["promptOmitted"], true);
        assert_eq!(p["subagents"][0]["result"], "x".repeat(400));
    }
}

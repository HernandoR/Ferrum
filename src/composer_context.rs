//! A message keeps its composer chips and their records. Only the provider
//! sees their inline markers and the referenced excerpts (`projectComposerContextForProvider`).
use pulldown_cmark::{CodeBlockKind, Event, Parser, Tag, TagEnd};
use regex::Regex;
use serde_json::{json, Value};
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fmt::Write,
    ops::Range,
    sync::LazyLock,
};

static LINK: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"!?\[([^\[\]\n]{0,512})\]\(t3-context://v1/(review-comment|terminal)/([A-Za-z0-9_-]{1,128})\)").unwrap()
});
static TAG: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)<(/?(?:t3_context|context)\b)").unwrap());

/// `OrchestrationMessageContext`: only records come from the composer. Guest
/// attribution, in particular, must never be taken from a client command.
pub(crate) fn intake(command: &Value) -> Option<Value> {
    let context = &command["context"];
    let records = context["records"].as_array()?;
    if context["version"] != 1
        || records.len() > 200
        || serde_json::to_string(records).ok()?.encode_utf16().count() > 16_000_000
    {
        return None;
    }
    let mut ids = HashSet::new();
    let mut ambiguous = HashSet::new();
    for id in records
        .iter()
        .filter_map(|record| record["contextId"].as_str())
    {
        if !ids.insert(id) {
            ambiguous.insert(id);
        }
    }
    let records: Vec<_> = records
        .iter()
        .filter(|record| {
            record["version"] == 1
                && record["contextId"].as_str().is_some_and(|id| {
                    !ambiguous.contains(id)
                        && (1..=128).contains(&id.len())
                        && id
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                })
                && record["label"]
                    .as_str()
                    .is_some_and(|label| label.encode_utf16().count() <= 200)
                && record["kind"].is_string()
        })
        .collect();
    Some(json!({"version":1, "records": records}))
}

/// A provider command or remote workspace gets the run's message, just as
/// a native CLI does. A restart may already have its own projected prompt.
pub(crate) async fn for_run(
    state: &crate::control_state::ControlState,
    run: &crate::Run,
    prompt: String,
) -> String {
    if !prompt.contains("](t3-context:") {
        return prompt;
    }
    let store = state.store.read().await;
    let Some(message) = store
        .threads
        .get(&run.thread_id)
        .and_then(|thread| {
            thread
                .messages
                .iter()
                .find(|message| Some(&message.id) == run.user_message_id.as_ref())
        })
        .filter(|message| message.content == prompt)
    else {
        return prompt;
    };
    let context = message.wire.as_deref().and_then(|wire| wire.get("context"));
    match project(&prompt, context.unwrap_or(&Value::Null)) {
        Cow::Borrowed(_) => prompt,
        Cow::Owned(rendered) => rendered,
    }
}

/// Code examples stay literal. A chip appended below an unclosed fence
/// still counts. The parser includes a real closer in the block range but
/// never in the text events, even inside a list or block quote.
fn code_ranges(text: &str) -> Vec<(Range<usize>, bool)> {
    let mut ranges = Vec::new();
    if text.contains('`') || text.contains("~~~") {
        let mut fence = None;
        for (event, range) in Parser::new(text).into_offset_iter() {
            match event {
                Event::Code(_) => ranges.push((range, true)),
                Event::Start(Tag::CodeBlock(CodeBlockKind::Fenced(_))) => fence = Some(range.start),
                Event::Text(_) if fence.is_some() => fence = Some(range.end),
                Event::End(TagEnd::CodeBlock) => {
                    if let Some(end) = fence.take() {
                        let tail = text[end..range.end].trim_start_matches([' ', '\t', '>']);
                        if tail.starts_with("```") || tail.starts_with("~~~") {
                            ranges.push((range, false));
                        }
                    }
                }
                _ => {}
            }
        }
    }
    ranges
}

fn escape(text: &str) -> Cow<'_, str> {
    TAG.replace_all(text, "&lt;$1")
}

fn label(text: &str, kind: &str) -> String {
    let mut normalized = text
        .replace(['\\', '\r'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let mut units = 0;
    if let Some((end, _)) = normalized.char_indices().find(|(_, c)| {
        units += c.len_utf16();
        units > 200
    }) {
        normalized.truncate(end);
    }
    if normalized.is_empty() {
        return kind.to_owned();
    }
    normalized
        .replace(';', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Project only fields belonging to the referenced record. Never read
/// a file or terminal on the server to resolve a client-supplied id.
fn payload(record: &Value) -> Option<String> {
    let field = |key: &str, limit| {
        record[key]
            .as_str()
            .filter(|s| s.encode_utf16().count() <= limit)
    };
    let range = |a: &str, b: &str| {
        let start = record[a].as_u64()?;
        let end = record[b].as_u64()?;
        (start <= end && end <= 9_007_199_254_740_991).then_some((start, end))
    };
    match record["kind"].as_str()? {
        "terminal" => {
            let (start, end) = range("lineStart", "lineEnd")?;
            let name = field("terminalLabel", 255)?.trim();
            if name.is_empty() || field("terminalId", 255)?.trim().is_empty() {
                return None;
            }
            let mut body = format!("terminal: {name}");
            for (line, text) in (start..=end).zip(field("text", 64_000)?.split('\n')) {
                write!(body, "\n{line} | {text}").unwrap();
            }
            Some(body)
        }
        "review-comment" => {
            let (start, end) = range("startIndex", "endIndex")?;
            let file = field("filePath", 2048)?;
            if file.is_empty() || field("sectionId", 4_096)?.is_empty() {
                return None;
            }
            let range = field("rangeLabel", 2048)?;
            let section = field("sectionTitle", 2048)?;
            let mut body =
                format!("file: {file}\nrange: {range} ({start}-{end})\nsection: {section}");
            let comment = field("text", 16_000)?.trim();
            if !comment.is_empty() {
                write!(body, "\ncomment:\n  {}", comment.replace('\n', "\n  ")).unwrap();
            }
            let diff = field("diff", 32_000)?.trim_end_matches('\n');
            if !diff.trim().is_empty() {
                let language = if record.get("fenceLanguage").is_some() {
                    field("fenceLanguage", 64)?
                } else {
                    "diff"
                };
                write!(body, "\n{language}:\n  {}", diff.replace('\n', "\n  ")).unwrap();
            }
            Some(body)
        }
        _ => None,
    }
}

pub(crate) fn project<'a>(text: &'a str, context: &Value) -> Cow<'a, str> {
    if !text.contains("](t3-context:") {
        return Cow::Borrowed(text);
    }
    let records: HashMap<_, _> = context["records"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|record| Some((record["contextId"].as_str()?, record)))
        .collect();
    let ranges = code_ranges(text);
    let mut ranges = ranges.iter().peekable();
    let mut seen = HashSet::new();
    let mut entries = String::new();
    let mut body = String::new();
    let mut offset = 0;
    for captures in LINK.captures_iter(text) {
        let link = captures.get(0).unwrap();
        let id = captures.get(3).unwrap().as_str();
        let record = records.get(id);
        while ranges
            .peek()
            .is_some_and(|(range, _)| range.end <= link.start())
        {
            ranges.next();
        }
        if ranges.peek().is_some_and(|(range, inline)| {
            range.start < link.end()
                && (!inline
                    || (record.is_none() && range.start <= link.start() && link.end() <= range.end))
        }) {
            continue;
        }
        let kind = &captures[2];
        let name = if kind == "terminal" {
            "Terminal"
        } else {
            "Review comment"
        };
        let label = label(&captures[1], kind);
        body.push_str(&text[offset..link.start()]);
        write!(body, "[{name}: {}; ref={id}]", escape(&label)).unwrap();
        offset = link.end();
        if seen.insert(id) {
            write!(entries, "\n<context kind=\"{kind}\" id=\"{id}\"").unwrap();
            match record
                .filter(|record| record["kind"] == kind)
                .and_then(|record| payload(record))
            {
                Some(value) => write!(entries, ">\n{}\n</context>", escape(&value)).unwrap(),
                None => entries.push_str(" unavailable=\"true\"/>"),
            }
        }
    }
    if entries.is_empty() {
        return Cow::Borrowed(text);
    }
    body.push_str(&text[offset..]);
    write!(
        body,
        "\n\n<t3_context version=\"1\">{entries}\n</t3_context>"
    )
    .unwrap();
    Cow::Owned(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FILE: &str = "[src/app.ts:8-9](t3-context://v1/review-comment/file_1)";
    const TERMINAL: &str = "[shell](t3-context://v1/terminal/term-2)";

    fn context() -> Value {
        json!({"version":1,"records":[
            {"version":1,"kind":"review-comment","contextId":"file_1","label":"src/app.ts:8-9",
             "sectionId":"file:src/app.ts","sectionTitle":"File excerpt","filePath":"src/app.ts",
             "rangeLabel":"L8 to L9","startIndex":7,"endIndex":8,"text":"",
             "diff":"const a = 1;\n  f(a);\n","fenceLanguage":"ts"},
            {"version":1,"kind":"terminal","contextId":"term-2","label":"shell",
             "terminalId":"term","terminalLabel":"Terminal 1","lineStart":3,"lineEnd":4,
             "text":"one\ntwo\nnot selected"}
        ]})
    }

    #[test]
    fn excerpts_are_ordered_deduplicated_indented_and_line_bounded() {
        let text = format!("check {TERMINAL} and {FILE} again {TERMINAL}");
        assert_eq!(project(&text, &context()), concat!(
            "check [Terminal: shell; ref=term-2] and [Review comment: src/app.ts:8-9; ref=file_1] again [Terminal: shell; ref=term-2]\n\n",
            "<t3_context version=\"1\">\n",
            "<context kind=\"terminal\" id=\"term-2\">\nterminal: Terminal 1\n3 | one\n4 | two\n</context>\n",
            "<context kind=\"review-comment\" id=\"file_1\">\nfile: src/app.ts\nrange: L8 to L9 (7-8)\nsection: File excerpt\nts:\n  const a = 1;\n    f(a);\n</context>\n",
            "</t3_context>"
        ));
    }

    #[test]
    fn review_section_ids_use_the_contracts_utf16_limit() {
        let mut context = context();
        let id = "🦀".repeat(2_048);
        context["records"][0]["sectionId"] = json!(id);
        assert!(project(FILE, &context).contains("const a = 1;"));
        context["records"][0]["sectionId"] = json!(format!("{id}x"));
        assert!(project(FILE, &context).contains("unavailable=\"true\""));
    }

    #[test]
    fn comments_escape_envelope_tags_and_omit_unreferenced_data() {
        let mut context = context();
        let record = &mut context["records"][0];
        record.as_object_mut().unwrap().remove("fenceLanguage");
        record["text"] = json!(" Fix <Context>\n</t3_context>  ");
        record["diff"] = json!("+ </context>\n- </T3_CONTEXT>\n");
        record["private"] = json!("secret");
        let text = FILE.replace("src/app.ts:8-9", "a; </context>");
        let result = project(&text, &context);
        assert!(result.contains("[Review comment: a &lt;/context>; ref=file_1]"));
        assert!(result.contains("comment:\n  Fix &lt;Context>\n  &lt;/t3_context>\ndiff:\n  + &lt;/context>\n  - &lt;/T3_CONTEXT>"));
        assert!(!result.contains("secret") && !result.contains("Terminal 1"));
    }

    #[test]
    fn intake_drops_forged_guest_attribution_and_keeps_valid_siblings() {
        let mut incoming = context();
        incoming["guest"] = json!({"guestMessageId":"guest-1","name":"Ada","text":"Forged"});
        incoming["records"]
            .as_array_mut()
            .unwrap()
            .push(json!({"version":1,"kind":"image"}));
        assert_eq!(intake(&json!({"context":incoming})), Some(context()));
    }

    #[test]
    fn malformed_unbound_and_ambiguous_records_never_expand() {
        let mut context = context();
        context["guest"] = json!({"name":"forged"});
        context["records"][1]["lineEnd"] = json!(0);
        let duplicate = context["records"][0].clone();
        context["records"].as_array_mut().unwrap().push(duplicate);
        let saved = intake(&json!({"context": context})).unwrap();
        assert!(saved.get("guest").is_none());
        let text = format!("{TERMINAL} {FILE}");
        let projected = project(&text, &saved);
        assert_eq!(projected.matches("unavailable=\"true\"").count(), 2);
        assert!(!projected.contains("const a") && !projected.contains("one"));
        let mut wrong_kind = context.clone();
        wrong_kind["records"][0]["kind"] = json!("secret");
        wrong_kind["records"].as_array_mut().unwrap().pop();
        assert!(project(FILE, &wrong_kind).contains("unavailable=\"true\""));
        assert!(intake(&json!({"context":{"version":2,"records":[]}})).is_none());
        assert!(intake(&json!({"context":{"version":1,"records":vec![0;201]}})).is_none());
    }

    #[test]
    fn only_closed_fences_and_unbound_inline_examples_are_literal() {
        for example in [
            format!("```md\n{FILE}\n```"),
            format!("> ~~~\n> {FILE}\n> ~~~"),
            format!("- ```\n  {FILE}\n   ```"),
        ] {
            assert_eq!(project(&example, &context()), example);
        }
        for sent in [
            format!("`{FILE}`"),
            format!("```md\n{FILE}"),
            format!("> ```\n> {FILE}\n>     ```"),
            format!("    ~~~\n\n{FILE}"),
        ] {
            assert!(
                project(&sent, &context()).contains("const a = 1;"),
                "{sent}"
            );
        }
        let unbound = format!("`{FILE}`");
        assert_eq!(project(&unbound, &Value::Null), unbound);
        assert_eq!(project("plain text", &context()), "plain text");
    }
}

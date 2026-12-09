//! Jira Cloud's rich text (Atlassian Document Format) to and from Markdown.
//! Reading keeps what Markdown can say and names the rest; writing produces
//! only nodes Jira's schema accepts where Markdown put them, since Jira refuses
//! a whole document over one bad node.

use pulldown_cmark::{CodeBlockKind, Event, HeadingLevel, Options, Parser, Tag, TagEnd};
use serde_json::{json, Value};

const ATTACHMENT: &str = "_(attachment, open in Jira to view)_";

const UNWRITABLE: &[&str] = &[
    "media",
    "mediaSingle",
    "mediaGroup",
    "mediaInline",
    "extension",
    "bodiedExtension",
    "inlineExtension",
    "layoutSection",
    "decisionList",
    "mention",
    "emoji",
    "status",
    "date",
    "expand",
    "nestedExpand",
    "panel",
    "inlineCard",
    "blockCard",
    "embedCard",
];

const WRITABLE_MARKS: &[&str] = &["link", "code", "strong", "em", "strike"];

fn is_node(value: &Value) -> bool {
    value.is_object() && value["type"].is_string()
}

fn children(node: &Value) -> Vec<&Value> {
    node["content"]
        .as_array()
        .map(|items| items.iter().filter(|item| is_node(item)).collect())
        .unwrap_or_default()
}

fn attr<'a>(node: &'a Value, key: &str) -> Option<&'a str> {
    node["attrs"][key]
        .as_str()
        .filter(|value| !value.is_empty())
}

fn positive_usize(value: &Value, default: usize) -> usize {
    value
        .as_u64()
        .or_else(|| value.as_f64().filter(|n| *n > 0.0).map(|n| n as u64))
        .and_then(|n| usize::try_from(n).ok())
        .filter(|n| *n > 0)
        .unwrap_or(default)
}

/// Jira's literal characters that Markdown would read as syntax; `_` inside a word is inert.
fn escape(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    for (idx, &ch) in chars.iter().enumerate() {
        let needs_escape = match ch {
            '\\' | '`' | '*' | '~' | '[' | ']' | '<' | '&' => true,
            '_' => {
                let prev_alnum = idx > 0 && chars[idx - 1].is_alphanumeric();
                let next_alnum = idx + 1 < chars.len() && chars[idx + 1].is_alphanumeric();
                !prev_alnum || !next_alnum
            }
            _ => false,
        };
        if needs_escape {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Line openers that would make a paragraph a heading, quote, list or setext underline.
fn escape_line_starts(text: &str) -> String {
    text.split('\n')
        .map(|line| {
            let bytes = line.as_bytes();
            let mut i = 0;
            while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                i += 1;
            }
            if i < bytes.len() && matches!(bytes[i], b'#' | b'>' | b'+' | b'=' | b'-') {
                return format!("{}\\{}", &line[..i], &line[i..]);
            }
            let digits_start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i > digits_start && i < bytes.len() && matches!(bytes[i], b'.' | b')') {
                return format!("{}\\{}", &line[..i], &line[i..]);
            }
            line.to_owned()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// A backtick run longer than any inside `code`, so the code cannot close its own fence.
fn fence(code: &str, least: usize) -> String {
    let mut max_run = 0usize;
    let mut run = 0usize;
    for b in code.bytes() {
        if b == b'`' {
            run += 1;
            max_run = max_run.max(run);
        } else {
            run = 0;
        }
    }
    "`".repeat(least.max(max_run + 1))
}

fn code_span(code: &str) -> String {
    let padded_spaces =
        code.starts_with(' ') && code.ends_with(' ') && code.bytes().any(|b| b != b' ');
    let pad = if code.starts_with('`') || code.ends_with('`') || padded_spaces {
        " "
    } else {
        ""
    };
    let ticks = fence(code, 1);
    format!("{ticks}{pad}{code}{pad}{ticks}")
}

/// A link destination Markdown reads back whole: parentheses escaped, spaces in angle brackets.
fn linked(text: String, marks: &[Value]) -> String {
    let href = marks
        .iter()
        .find(|mark| mark["type"] == "link")
        .and_then(|mark| mark["attrs"]["href"].as_str());
    let Some(href) = href else {
        return text;
    };
    if href.chars().any(char::is_whitespace) {
        let mut escaped = String::with_capacity(href.len());
        for ch in href.chars() {
            if matches!(ch, '\\' | '<' | '>') {
                escaped.push('\\');
            }
            escaped.push(ch);
        }
        format!("[{text}](<{escaped}>)")
    } else {
        let mut escaped = String::with_capacity(href.len());
        for ch in href.chars() {
            if matches!(ch, '\\' | '(' | ')') {
                escaped.push('\\');
            }
            escaped.push(ch);
        }
        format!("[{text}]({escaped})")
    }
}

fn format_date_timestamp(value: &Value) -> String {
    let ms = match value {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    };
    let Some(ms) = ms else {
        return String::new();
    };
    let nanos = i128::from(ms) * 1_000_000;
    let Ok(dt) = time::OffsetDateTime::from_unix_timestamp_nanos(nanos) else {
        return String::new();
    };
    let utc = dt.to_offset(time::UtcOffset::UTC);
    format!(
        "{:04}-{:02}-{:02}",
        utc.year(),
        u8::from(utc.month()),
        utc.day()
    )
}

fn inline(node: &Value) -> String {
    match node["type"].as_str().unwrap_or("") {
        "text" => {
            let marks = node["marks"].as_array().map(Vec::as_slice).unwrap_or(&[]);
            let raw = node["text"].as_str().unwrap_or("");
            if marks.iter().any(|mark| mark["type"] == "code") {
                return linked(code_span(raw), marks);
            }
            let leading_len = raw.len() - raw.trim_start().len();
            let before = &raw[..leading_len];
            let rest = &raw[leading_len..];
            let core = rest.trim_end();
            let after = &rest[core.len()..];
            if core.is_empty() {
                return raw.to_owned();
            }
            let mut text = escape(core);
            for mark in marks {
                match mark["type"].as_str() {
                    Some("strong") => text = format!("**{text}**"),
                    Some("em") => text = format!("*{text}*"),
                    Some("strike") => text = format!("~~{text}~~"),
                    _ => {}
                }
            }
            format!("{before}{}{after}", linked(text, marks))
        }
        "hardBreak" => "\\\n".to_owned(),
        "mention" => attr(node, "text").unwrap_or("@someone").to_owned(),
        "emoji" => attr(node, "text")
            .or_else(|| attr(node, "shortName"))
            .unwrap_or("")
            .to_owned(),
        "inlineCard" => attr(node, "url").unwrap_or("").to_owned(),
        "status" => attr(node, "text").unwrap_or("").to_owned(),
        "date" => format_date_timestamp(&node["attrs"]["timestamp"]),
        "mediaInline" => ATTACHMENT.to_owned(),
        _ => children(node).into_iter().map(inline).collect(),
    }
}

fn inlines(node: &Value) -> String {
    children(node).into_iter().map(inline).collect()
}

fn indent(text: &str, prefix: &str) -> String {
    let trimmed_prefix = prefix.trim_end();
    text.split('\n')
        .map(|line| {
            if line.is_empty() {
                trimmed_prefix.to_owned()
            } else {
                format!("{prefix}{line}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn list(node: &Value, marker: impl Fn(usize) -> String) -> String {
    children(node)
        .into_iter()
        .enumerate()
        .map(|(index, item)| {
            let lead = marker(index);
            let kids = children(item);
            let mut body = String::new();
            for (at, child) in kids.iter().enumerate() {
                body.push_str(&block(child));
                if let Some(next) = kids.get(at + 1) {
                    let loose = next["type"] == "paragraph"
                        || (next["type"] == "orderedList"
                            && positive_usize(&next["attrs"]["order"], 1) != 1);
                    body.push_str(if loose { "\n\n" } else { "\n" });
                }
            }
            let pad = " ".repeat(lead.len());
            let indented = indent(&body, &pad);
            let rest = indented.get(lead.len()..).unwrap_or("");
            format!("{lead}{rest}")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn table(node: &Value) -> String {
    let rows: Vec<Vec<String>> = children(node)
        .into_iter()
        .map(|row| {
            children(row)
                .into_iter()
                .map(|cell| {
                    blocks(&children(cell), " ")
                        .replace("\\\n", " ")
                        .replace('\n', " ")
                        .replace('|', "\\|")
                })
                .collect()
        })
        .collect();
    let width = rows.iter().map(Vec::len).max().unwrap_or(0);
    let Some((head, rest)) = rows.split_first() else {
        return String::new();
    };
    if width == 0 {
        return String::new();
    }
    let format_line = |cells: &[String]| {
        let mut padded: Vec<&str> = cells.iter().map(String::as_str).collect();
        padded.resize(width, "");
        format!("| {} |", padded.join(" | "))
    };
    let sep = vec!["---".to_owned(); width];
    let mut lines = Vec::with_capacity(rows.len() + 1);
    lines.push(format_line(head));
    lines.push(format_line(&sep));
    for row in rest {
        lines.push(format_line(row));
    }
    lines.join("\n")
}

fn block(node: &Value) -> String {
    match node["type"].as_str().unwrap_or("") {
        "paragraph" => escape_line_starts(&inlines(node)),
        "heading" => {
            let level = positive_usize(&node["attrs"]["level"], 1).clamp(1, 6);
            let content = inlines(node);
            let hashes = content.bytes().rev().take_while(|b| *b == b'#').count();
            let safe = if hashes > 0 {
                let split = content.len() - hashes;
                format!("{}\\{}", &content[..split], &content[split..])
            } else {
                content
            };
            format!("{} {safe}", "#".repeat(level))
        }
        "bulletList" => list(node, |_| "- ".to_owned()),
        "orderedList" => {
            let start = positive_usize(&node["attrs"]["order"], 1);
            list(node, |index| format!("{}. ", start + index))
        }
        "taskList" => children(node)
            .into_iter()
            .map(|item| {
                let mark = if item["attrs"]["state"] == "DONE" {
                    "x"
                } else {
                    " "
                };
                format!("- [{mark}] {}", inlines(item))
            })
            .collect::<Vec<_>>()
            .join("\n"),
        "codeBlock" => {
            let code: String = children(node)
                .into_iter()
                .filter_map(|child| child["text"].as_str())
                .collect();
            let ticks = fence(&code, 3);
            let lang = attr(node, "language").unwrap_or("");
            format!("{ticks}{lang}\n{code}\n{ticks}")
        }
        "blockquote" | "panel" => indent(&blocks(&children(node), "\n\n"), "> "),
        "rule" => "---".to_owned(),
        "expand" | "nestedExpand" => {
            let mut parts = Vec::new();
            if let Some(title) = attr(node, "title") {
                parts.push(format!("**{title}**"));
            }
            parts.push(blocks(&children(node), "\n\n"));
            parts.join("\n\n")
        }
        "table" => table(node),
        "mediaSingle" | "mediaGroup" => ATTACHMENT.to_owned(),
        "blockCard" | "embedCard" => attr(node, "url").unwrap_or("").to_owned(),
        _ => {
            if node.get("content").is_none() {
                inline(node)
            } else {
                blocks(&children(node), "\n\n")
            }
        }
    }
}

fn blocks(nodes: &[&Value], separator: &str) -> String {
    nodes
        .iter()
        .map(|node| block(node))
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join(separator)
}

/// Markdown for a description or comment body; empty for none. Jira sends null for no text.
pub(crate) fn adf_to_markdown(document: &Value) -> String {
    if let Some(text) = document.as_str() {
        return text.to_owned();
    }
    if is_node(document) {
        blocks(&children(document), "\n\n")
    } else {
        String::new()
    }
}

fn merged(node: &Value) -> bool {
    let span = |key: &str| {
        node["attrs"][key]
            .as_u64()
            .or_else(|| node["attrs"][key].as_f64().map(|n| n as u64))
            .unwrap_or(1)
    };
    span("colspan") > 1 || span("rowspan") > 1
}

/// Reports whether `document` contains ADF constructs `markdown_to_adf` cannot write back.
pub(crate) fn has_unwritable_content(document: &Value) -> bool {
    if !is_node(document) {
        return false;
    }
    let kind = document["type"].as_str().unwrap_or("");
    if UNWRITABLE.contains(&kind) || merged(document) {
        return true;
    }
    let kids = children(document);
    if matches!(kind, "tableCell" | "tableHeader")
        && (kids.len() > 1
            || kids.iter().any(|child| child["type"] != "paragraph")
            || kids.iter().any(|child| {
                children(child)
                    .iter()
                    .any(|leaf| leaf["type"] == "hardBreak")
            }))
    {
        return true;
    }
    if kind == "taskList" && kids.iter().any(|child| child["type"] == "taskList") {
        return true;
    }
    if document["marks"].as_array().is_some_and(|marks| {
        marks.iter().any(|mark| {
            !mark["type"]
                .as_str()
                .is_some_and(|t| WRITABLE_MARKS.contains(&t))
        })
    }) {
        return true;
    }
    kids.into_iter().any(has_unwritable_content)
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Mark {
    Strong,
    Em,
    Strike,
    Code,
    Link(String),
}

impl Mark {
    fn kind(&self) -> &'static str {
        match self {
            Self::Strong => "strong",
            Self::Em => "em",
            Self::Strike => "strike",
            Self::Code => "code",
            Self::Link(_) => "link",
        }
    }

    fn to_json(&self) -> Value {
        match self {
            Self::Link(href) => json!({"type": "link", "attrs": {"href": href}}),
            _ => json!({"type": self.kind()}),
        }
    }
}

/// Jira takes one mark of each type, and code beside nothing but a link; the outer mark wins.
fn normalize_marks(marks: &[Mark]) -> Vec<Mark> {
    let has_code = marks.iter().any(|mark| matches!(mark, Mark::Code));
    let mut kept: Vec<Mark> = Vec::new();
    for mark in marks {
        if has_code && !matches!(mark, Mark::Code | Mark::Link(_)) {
            continue;
        }
        if !kept.iter().any(|other| other.kind() == mark.kind()) {
            kept.push(mark.clone());
        }
    }
    kept
}

#[derive(Clone, Debug)]
enum MdInline {
    Text { text: String, marks: Vec<Mark> },
    HardBreak,
}

#[derive(Clone, Debug)]
struct MdListItem {
    offset: usize,
    checked: Option<bool>,
    blocks: Vec<MdBlock>,
}

#[derive(Clone, Debug)]
struct MdTableRow {
    header: bool,
    cells: Vec<Vec<MdInline>>,
}

#[derive(Clone, Debug)]
enum MdBlock {
    Paragraph(Vec<MdInline>),
    Heading {
        depth: u8,
        content: Vec<MdInline>,
    },
    Code {
        lang: Option<String>,
        value: String,
    },
    ThematicBreak,
    BlockQuote(Vec<MdBlock>),
    List {
        offset: usize,
        ordered: bool,
        start: u64,
        items: Vec<MdListItem>,
    },
    Table(Vec<MdTableRow>),
}

enum Container {
    Root(Vec<MdBlock>),
    Paragraph(Vec<MdInline>),
    Heading {
        depth: u8,
        content: Vec<MdInline>,
    },
    CodeBlock {
        lang: Option<String>,
        value: String,
    },
    BlockQuote(Vec<MdBlock>),
    List {
        offset: usize,
        ordered: bool,
        start: u64,
        items: Vec<MdListItem>,
    },
    Item {
        offset: usize,
        checked: Option<bool>,
        blocks: Vec<MdBlock>,
        pending_inlines: Vec<MdInline>,
    },
    Table(Vec<MdTableRow>),
    TableRow {
        header: bool,
        cells: Vec<Vec<MdInline>>,
    },
    TableCell(Vec<MdInline>),
    Image {
        url: String,
        alt: String,
    },
}

fn push_inline_text(target: &mut Vec<MdInline>, value: &str, marks: &[Mark]) {
    if value.is_empty() {
        return;
    }
    let normalized = normalize_marks(marks);
    if let Some(MdInline::Text {
        text: prev_text,
        marks: prev_marks,
    }) = target.last_mut()
    {
        if *prev_marks == normalized {
            prev_text.push_str(value);
            return;
        }
    }
    target.push(MdInline::Text {
        text: value.to_owned(),
        marks: normalized,
    });
}

fn push_inline(stack: &mut [Container], item: MdInline) {
    for container in stack.iter_mut().rev() {
        match container {
            Container::Paragraph(inlines)
            | Container::Heading {
                content: inlines, ..
            }
            | Container::TableCell(inlines) => {
                match item {
                    MdInline::Text { text, marks } => push_inline_text(inlines, &text, &marks),
                    MdInline::HardBreak => inlines.push(MdInline::HardBreak),
                }
                return;
            }
            Container::Item {
                pending_inlines, ..
            } => {
                match item {
                    MdInline::Text { text, marks } => {
                        push_inline_text(pending_inlines, &text, &marks)
                    }
                    MdInline::HardBreak => pending_inlines.push(MdInline::HardBreak),
                }
                return;
            }
            Container::Image { alt, .. } => {
                if let MdInline::Text { text, .. } = item {
                    alt.push_str(&text);
                }
                return;
            }
            Container::CodeBlock { value, .. } => {
                if let MdInline::Text { text, .. } = item {
                    value.push_str(&text);
                }
                return;
            }
            _ => {}
        }
    }
}

fn flush_item_inlines(container: &mut Container) {
    if let Container::Item {
        blocks,
        pending_inlines,
        ..
    } = container
    {
        if !pending_inlines.is_empty() {
            blocks.push(MdBlock::Paragraph(std::mem::take(pending_inlines)));
        }
    }
}

fn push_block(stack: &mut [Container], block: MdBlock) {
    for container in stack.iter_mut().rev() {
        match container {
            Container::Root(blocks) | Container::BlockQuote(blocks) => {
                blocks.push(block);
                return;
            }
            Container::Item {
                blocks,
                pending_inlines,
                ..
            } => {
                if !pending_inlines.is_empty() {
                    blocks.push(MdBlock::Paragraph(std::mem::take(pending_inlines)));
                }
                blocks.push(block);
                return;
            }
            _ => {}
        }
    }
}

fn heading_depth(level: HeadingLevel) -> u8 {
    match level {
        HeadingLevel::H1 => 1,
        HeadingLevel::H2 => 2,
        HeadingLevel::H3 => 3,
        HeadingLevel::H4 => 4,
        HeadingLevel::H5 => 5,
        HeadingLevel::H6 => 6,
    }
}

fn parse_markdown(markdown: &str) -> Vec<MdBlock> {
    let options =
        Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS;
    let parser = Parser::new_ext(markdown, options).into_offset_iter();
    let mut stack = vec![Container::Root(Vec::new())];
    let mut marks: Vec<Mark> = Vec::new();

    for (event, range) in parser {
        match event {
            Event::Start(tag) => match tag {
                Tag::Paragraph => stack.push(Container::Paragraph(Vec::new())),
                Tag::Heading { level, .. } => stack.push(Container::Heading {
                    depth: heading_depth(level),
                    content: Vec::new(),
                }),
                Tag::CodeBlock(kind) => {
                    let lang = match kind {
                        CodeBlockKind::Fenced(info) => info
                            .split_whitespace()
                            .next()
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned),
                        CodeBlockKind::Indented => None,
                    };
                    stack.push(Container::CodeBlock {
                        lang,
                        value: String::new(),
                    });
                }
                Tag::BlockQuote(_) => stack.push(Container::BlockQuote(Vec::new())),
                Tag::List(start) => {
                    if let Some(top) = stack.last_mut() {
                        flush_item_inlines(top);
                    }
                    stack.push(Container::List {
                        offset: range.start,
                        ordered: start.is_some(),
                        start: start.unwrap_or(1),
                        items: Vec::new(),
                    });
                }
                Tag::Item => stack.push(Container::Item {
                    offset: range.start,
                    checked: None,
                    blocks: Vec::new(),
                    pending_inlines: Vec::new(),
                }),
                Tag::Table(_) => stack.push(Container::Table(Vec::new())),
                Tag::TableHead => stack.push(Container::TableRow {
                    header: true,
                    cells: Vec::new(),
                }),
                Tag::TableRow => stack.push(Container::TableRow {
                    header: false,
                    cells: Vec::new(),
                }),
                Tag::TableCell => stack.push(Container::TableCell(Vec::new())),
                Tag::Strong => marks.push(Mark::Strong),
                Tag::Emphasis => marks.push(Mark::Em),
                Tag::Strikethrough => marks.push(Mark::Strike),
                Tag::Link { dest_url, .. } => marks.push(Mark::Link(dest_url.into_string())),
                Tag::Image { dest_url, .. } => stack.push(Container::Image {
                    url: dest_url.into_string(),
                    alt: String::new(),
                }),
                _ => {}
            },
            Event::End(tag) => match tag {
                TagEnd::Paragraph => {
                    if let Some(Container::Paragraph(inlines)) = stack.pop() {
                        push_block(&mut stack, MdBlock::Paragraph(inlines));
                    }
                }
                TagEnd::Heading(_) => {
                    if let Some(Container::Heading { depth, content }) = stack.pop() {
                        push_block(&mut stack, MdBlock::Heading { depth, content });
                    }
                }
                TagEnd::CodeBlock => {
                    if let Some(Container::CodeBlock { lang, mut value }) = stack.pop() {
                        if value.ends_with('\n') {
                            value.pop();
                            if value.ends_with('\r') {
                                value.pop();
                            }
                        }
                        push_block(&mut stack, MdBlock::Code { lang, value });
                    }
                }
                TagEnd::BlockQuote(_) => {
                    if let Some(Container::BlockQuote(blocks)) = stack.pop() {
                        push_block(&mut stack, MdBlock::BlockQuote(blocks));
                    }
                }
                TagEnd::List(_) => {
                    if let Some(Container::List {
                        offset,
                        ordered,
                        start,
                        items,
                    }) = stack.pop()
                    {
                        push_block(
                            &mut stack,
                            MdBlock::List {
                                offset,
                                ordered,
                                start,
                                items,
                            },
                        );
                    }
                }
                TagEnd::Item => {
                    if let Some(mut item) = stack.pop() {
                        flush_item_inlines(&mut item);
                        if let Container::Item {
                            offset,
                            checked,
                            blocks,
                            ..
                        } = item
                        {
                            if let Some(Container::List { items, .. }) = stack.last_mut() {
                                items.push(MdListItem {
                                    offset,
                                    checked,
                                    blocks,
                                });
                            }
                        }
                    }
                }
                TagEnd::Table => {
                    if let Some(Container::Table(rows)) = stack.pop() {
                        push_block(&mut stack, MdBlock::Table(rows));
                    }
                }
                TagEnd::TableHead | TagEnd::TableRow => {
                    if let Some(Container::TableRow { header, cells }) = stack.pop() {
                        if let Some(Container::Table(rows)) = stack.last_mut() {
                            rows.push(MdTableRow { header, cells });
                        }
                    }
                }
                TagEnd::TableCell => {
                    if let Some(Container::TableCell(inlines)) = stack.pop() {
                        if let Some(Container::TableRow { cells, .. }) = stack.last_mut() {
                            cells.push(inlines);
                        }
                    }
                }
                TagEnd::Strong | TagEnd::Emphasis | TagEnd::Strikethrough | TagEnd::Link => {
                    marks.pop();
                }
                TagEnd::Image => {
                    if let Some(Container::Image { url, alt }) = stack.pop() {
                        let label = if alt.is_empty() { url.clone() } else { alt };
                        let mut image_marks = marks.clone();
                        image_marks.push(Mark::Link(url));
                        push_inline(
                            &mut stack,
                            MdInline::Text {
                                text: label,
                                marks: image_marks,
                            },
                        );
                    }
                }
                _ => {}
            },
            Event::Text(text) => {
                push_inline(
                    &mut stack,
                    MdInline::Text {
                        text: text.into_string(),
                        marks: marks.clone(),
                    },
                );
            }
            Event::Code(code) => {
                let mut code_marks = marks.clone();
                code_marks.push(Mark::Code);
                push_inline(
                    &mut stack,
                    MdInline::Text {
                        text: code.into_string(),
                        marks: code_marks,
                    },
                );
            }
            Event::SoftBreak => {
                push_inline(
                    &mut stack,
                    MdInline::Text {
                        text: "\n".to_owned(),
                        marks: marks.clone(),
                    },
                );
            }
            Event::HardBreak => {
                push_inline(&mut stack, MdInline::HardBreak);
            }
            Event::Rule => {
                push_block(&mut stack, MdBlock::ThematicBreak);
            }
            Event::TaskListMarker(checked) => match stack.as_mut_slice() {
                [.., Container::Item { checked: slot, .. }]
                | [.., Container::Item { checked: slot, .. }, Container::Paragraph(_)] => {
                    *slot = Some(checked);
                }
                _ => {}
            },
            Event::Html(html) => {
                let text = html.trim_end_matches(['\r', '\n']);
                if !text.is_empty() {
                    let in_inline = matches!(
                        stack.last(),
                        Some(
                            Container::Paragraph(_)
                                | Container::Heading { .. }
                                | Container::TableCell(_)
                                | Container::Image { .. }
                        )
                    );
                    if in_inline {
                        push_inline(
                            &mut stack,
                            MdInline::Text {
                                text: text.to_owned(),
                                marks: marks.clone(),
                            },
                        );
                    } else {
                        push_block(
                            &mut stack,
                            MdBlock::Paragraph(vec![MdInline::Text {
                                text: text.to_owned(),
                                marks: Vec::new(),
                            }]),
                        );
                    }
                }
            }
            Event::InlineHtml(html) => {
                push_inline(
                    &mut stack,
                    MdInline::Text {
                        text: html.into_string(),
                        marks: marks.clone(),
                    },
                );
            }
            _ => {}
        }
    }

    match stack.into_iter().next() {
        Some(Container::Root(blocks)) => blocks,
        _ => Vec::new(),
    }
}

fn adf_text(value: &str, marks: &[Mark]) -> Option<Value> {
    if value.is_empty() {
        return None;
    }
    let kept = normalize_marks(marks);
    if kept.is_empty() {
        Some(json!({"type": "text", "text": value}))
    } else {
        let marks_json: Vec<Value> = kept.iter().map(Mark::to_json).collect();
        Some(json!({"type": "text", "text": value, "marks": marks_json}))
    }
}

fn adf_inlines(items: &[MdInline], lead: &str) -> Vec<Value> {
    let mut out = Vec::new();
    if let Some(node) = adf_text(lead, &[]) {
        out.push(node);
    }
    for item in items {
        match item {
            MdInline::Text { text, marks } => {
                if let Some(node) = adf_text(text, marks) {
                    out.push(node);
                }
            }
            MdInline::HardBreak => out.push(json!({"type": "hardBreak"})),
        }
    }
    out
}

fn adf_paragraph(items: &[MdInline], lead: &str) -> Value {
    json!({"type": "paragraph", "content": adf_inlines(items, lead)})
}

fn is_checklist(ordered: bool, items: &[MdListItem]) -> bool {
    !ordered
        && !items.is_empty()
        && items.iter().all(|item| {
            item.checked.is_some()
                && item.blocks.len() == 1
                && matches!(item.blocks[0], MdBlock::Paragraph(_))
        })
}

/// `nested` is inside a list item or quote, where Jira takes only text, lists and code.
fn to_adf_blocks(block: &MdBlock, nested: bool) -> Vec<Value> {
    match block {
        MdBlock::Paragraph(content) => vec![adf_paragraph(content, "")],
        MdBlock::Heading { depth, content } => {
            if nested {
                vec![adf_paragraph(content, "")]
            } else {
                vec![json!({
                    "type": "heading",
                    "attrs": {"level": depth},
                    "content": adf_inlines(content, ""),
                })]
            }
        }
        MdBlock::Code { lang, value } => {
            let content: Vec<Value> = adf_text(value, &[]).into_iter().collect();
            let mut node = json!({"type": "codeBlock"});
            if let Some(language) = lang {
                node["attrs"] = json!({"language": language});
            }
            node["content"] = json!(content);
            vec![node]
        }
        MdBlock::ThematicBreak => {
            if nested {
                Vec::new()
            } else {
                vec![json!({"type": "rule"})]
            }
        }
        MdBlock::BlockQuote(children) => {
            let content: Vec<Value> = children
                .iter()
                .flat_map(|child| to_adf_blocks(child, true))
                .collect();
            if nested {
                content
            } else {
                vec![json!({"type": "blockquote", "content": content})]
            }
        }
        MdBlock::List {
            offset,
            ordered,
            start,
            items,
        } => {
            if !nested && is_checklist(*ordered, items) {
                let task_items: Vec<Value> = items
                    .iter()
                    .map(|item| {
                        let content = match &item.blocks[0] {
                            MdBlock::Paragraph(inlines) => adf_inlines(inlines, ""),
                            _ => Vec::new(),
                        };
                        json!({
                            "type": "taskItem",
                            "attrs": {
                                "localId": format!("task-{}", item.offset),
                                "state": if item.checked == Some(true) { "DONE" } else { "TODO" },
                            },
                            "content": content,
                        })
                    })
                    .collect();
                return vec![json!({
                    "type": "taskList",
                    "attrs": {"localId": format!("task-{offset}")},
                    "content": task_items,
                })];
            }
            let list_items: Vec<Value> = items
                .iter()
                .map(|item| {
                    let lead = match item.checked {
                        None => "",
                        Some(true) => "[x] ",
                        Some(false) => "[ ] ",
                    };
                    let mut body = Vec::new();
                    match item.blocks.split_first() {
                        Some((MdBlock::Paragraph(first), rest)) => {
                            body.push(adf_paragraph(first, lead));
                            for child in rest {
                                body.extend(to_adf_blocks(child, true));
                            }
                        }
                        _ => {
                            body.push(adf_paragraph(&[], lead));
                            for child in &item.blocks {
                                body.extend(to_adf_blocks(child, true));
                            }
                        }
                    }
                    json!({"type": "listItem", "content": body})
                })
                .collect();
            let mut node = json!({"type": if *ordered { "orderedList" } else { "bulletList" }});
            if *ordered && *start != 1 {
                node["attrs"] = json!({"order": start});
            }
            node["content"] = json!(list_items);
            vec![node]
        }
        MdBlock::Table(rows) => {
            if nested {
                rows.iter()
                    .flat_map(|row| row.cells.iter().map(|cell| adf_paragraph(cell, "")))
                    .collect()
            } else {
                let adf_rows: Vec<Value> = rows
                    .iter()
                    .map(|row| {
                        let cell_type = if row.header {
                            "tableHeader"
                        } else {
                            "tableCell"
                        };
                        let cells: Vec<Value> = row
                            .cells
                            .iter()
                            .map(|cell| {
                                json!({
                                    "type": cell_type,
                                    "content": [adf_paragraph(cell, "")],
                                })
                            })
                            .collect();
                        json!({"type": "tableRow", "content": cells})
                    })
                    .collect();
                vec![json!({"type": "table", "content": adf_rows})]
            }
        }
    }
}

pub(crate) fn markdown_to_adf(markdown: &str) -> Value {
    let blocks = parse_markdown(markdown);
    let content: Vec<Value> = blocks
        .iter()
        .flat_map(|block| to_adf_blocks(block, false))
        .collect();
    json!({
        "version": 1,
        "type": "doc",
        "content": content,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const MARKDOWN: &str = concat!(
        "# Crash on launch\n\n",
        "Opens **then** *dies* with `EPIPE`, see [the log](https://logs.test/1).\n\n",
        "- first\n- second\n  1. nested\n\n",
        "```ts\nconst a = 1;\n```\n\n",
        "> quoted\n\n",
        "- [x] shipped\n- [ ] review\n\n",
        "## Release \\#\n\n",
        "Line one\\\nline two, [go](https://a.test/a\\)b) and [docs](<https://a.test/a\\\\) b>)\n\n",
        "- first\n\n  second\n\n  2. third\n\n",
        "| a | b |\n| --- | --- |\n| 1 | 2 |\n\n",
        "---\n\n",
        "Typed \\*stars\\*, \\_under\\_ but snake_case, \\~\\~gone\\~\\~, \\[box\\] \\<b> \\& a \\\\ \\`tick\\`\n\n",
        "\\# heading\n\\> quote\n\\- list\n\\+ list\n1\\. list\n2\\) list\n\\=== setext\n\n",
        "Run ``a ` b`` or `` `edge` `` or `  padded  `.\n\n",
        "````md\n```\nnested\n```\n````"
    );

    #[test]
    fn writes_markdown_as_jira_document_and_reads_it_back_unchanged() {
        let document = markdown_to_adf(MARKDOWN);
        assert_eq!(adf_to_markdown(&document), MARKDOWN);
        let task_list = document["content"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["type"] == "taskList")
            .expect("taskList node");
        let items = task_list["content"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["type"], "taskItem");
        assert_eq!(items[0]["attrs"]["state"], "DONE");
        assert_eq!(items[0]["content"][0]["text"], "shipped");
        assert_eq!(items[1]["type"], "taskItem");
        assert_eq!(items[1]["attrs"]["state"], "TODO");
        assert_eq!(items[1]["content"][0]["text"], "review");
        assert!(!has_unwritable_content(&document));
    }

    #[test]
    fn reads_unwritable_adf_as_text_and_reports_it_unwritable() {
        let text = |v: &str| json!({"type": "text", "text": v});
        let paragraph = |v: &str| json!({"type": "paragraph", "content": [text(v)]});
        let mention = json!({"type": "mention", "attrs": {"id": "1", "text": "@Theo"}});
        let card = json!({"type": "inlineCard", "attrs": {"url": "https://acme.atlassian.net/browse/ENG-1"}});
        let status = json!({"type": "status", "attrs": {"text": "In Progress", "color": "blue"}});
        let emoji = json!({"type": "emoji", "attrs": {"shortName": ":tada:", "text": "🎉"}});
        let underlined =
            json!({"type": "text", "text": " today", "marks": [{"type": "underline"}]});
        let merged_header = json!({
            "type": "tableHeader",
            "attrs": {"colspan": 2},
            "content": [paragraph("Both")],
        });
        let document = json!({
            "type": "doc",
            "content": [
                {
                    "type": "paragraph",
                    "content": [
                        mention,
                        text(" see "),
                        card,
                        text(" is "),
                        status,
                        text(" "),
                        emoji,
                        underlined,
                    ],
                },
                {
                    "type": "table",
                    "content": [
                        {"type": "tableRow", "content": [merged_header]},
                        {
                            "type": "tableRow",
                            "content": [
                                {"type": "tableCell", "content": [paragraph("1")]},
                                {"type": "tableCell", "content": [paragraph("2")]},
                            ],
                        },
                    ],
                },
                {"type": "mediaSingle", "content": [{"type": "media", "attrs": {"id": "m"}}]},
            ],
        });
        assert_eq!(
            adf_to_markdown(&document),
            [
                "@Theo see https://acme.atlassian.net/browse/ENG-1 is In Progress 🎉 today",
                "| Both |  |\n| --- | --- |\n| 1 | 2 |",
                "_(attachment, open in Jira to view)_",
            ]
            .join("\n\n")
        );
        let lossy = vec![
            mention,
            card,
            status,
            emoji,
            underlined,
            json!({"type": "text", "text": "red", "marks": [{"type": "textColor", "attrs": {"color": "#ff0000"}}]}),
            json!({"type": "text", "text": "2", "marks": [{"type": "subsup", "attrs": {"type": "sup"}}]}),
            json!({"type": "paragraph", "content": [text("centred")], "marks": [{"type": "alignment", "attrs": {"align": "center"}}]}),
            merged_header,
            json!({"type": "tableCell", "attrs": {"rowspan": 2}, "content": [paragraph("tall")]}),
        ];
        for node in lossy {
            assert!(
                has_unwritable_content(&json!({"type": "doc", "content": [node]})),
                "expected unwritable: {node}"
            );
        }
        assert!(has_unwritable_content(&document));
        assert_eq!(adf_to_markdown(&Value::Null), "");
    }

    #[test]
    fn preserves_loose_and_multi_paragraph_and_nested_task_lists() {
        // Single-paragraph loose checklist emits ADF taskList/taskItem.
        let loose = markdown_to_adf("- [x] shipped\n\n- [ ] review");
        assert_eq!(loose["content"][0]["type"], "taskList");
        assert_eq!(loose["content"][0]["content"][0]["type"], "taskItem");
        assert_eq!(loose["content"][0]["content"][0]["attrs"]["state"], "DONE");
        assert_eq!(
            loose["content"][0]["content"][0]["content"][0]["text"],
            "shipped"
        );
        assert_eq!(loose["content"][0]["content"][1]["attrs"]["state"], "TODO");
        assert_eq!(
            loose["content"][0]["content"][1]["content"][0]["text"],
            "review"
        );

        // Multi-paragraph task item cannot be a Jira taskItem; falls back to bulletList with "[x] ".
        let multi = markdown_to_adf("- [x] first\n\n  second\n\n- [ ] third");
        assert_eq!(multi["content"][0]["type"], "bulletList");
        let items = multi["content"][0]["content"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["content"][0]["content"][0]["text"], "[x] ");
        assert_eq!(items[0]["content"][0]["content"][1]["text"], "first");
        assert_eq!(items[0]["content"][1]["content"][0]["text"], "second");
        assert_eq!(items[1]["content"][0]["content"][0]["text"], "[ ] ");
        assert_eq!(items[1]["content"][0]["content"][1]["text"], "third");

        // Nested task list falls back to bulletList preserving checkboxes on both levels.
        let nested = markdown_to_adf("- [x] parent\n  - [ ] child");
        assert_eq!(nested["content"][0]["type"], "bulletList");
        let parent = &nested["content"][0]["content"][0];
        assert_eq!(parent["content"][0]["content"][0]["text"], "[x] ");
        assert_eq!(parent["content"][0]["content"][1]["text"], "parent");
        assert_eq!(parent["content"][1]["type"], "bulletList");
        assert_eq!(
            parent["content"][1]["content"][0]["content"][0]["content"][0]["text"],
            "[ ] "
        );
        assert_eq!(
            parent["content"][1]["content"][0]["content"][0]["content"][1]["text"],
            "child"
        );
    }
}

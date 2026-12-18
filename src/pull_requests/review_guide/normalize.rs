//! The reference's `pullRequestReviewGuideNormalize.ts`: reads a pull
//! request's diff into per-file old and new line ranges, then keeps a
//! generated guide to changed files, lines, notes and questions.
use regex::Regex;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

/// `MAX_EXCERPT_LINES`: an excerpt spans at most this many lines.
const MAX_EXCERPT_LINES: u64 = 25;
/// `HUNK_HEADER`: a unified diff hunk header's old and new ranges.
const HUNK_HEADER: &str = r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LineRange {
    pub(super) start: u64,
    pub(super) end: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct FileHunks {
    pub(super) new: Vec<LineRange>,
    pub(super) old: Vec<LineRange>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct ReviewGuideChange {
    pub(super) files: Vec<String>,
    pub(super) hunks: HashMap<String, FileHunks>,
}

/// `headerPath`: the path on a `--- ` or `+++ ` line, with git's quoting
/// undone and a tab-terminated timestamp removed.
pub(super) fn header_path(line: &str, prefix: &str) -> Option<String> {
    let rest = line.get(4..)?;
    let token = rest.split('\t').next().unwrap_or_default();
    let path = if token.starts_with('"') {
        unquote_git_patch_path(token)
    } else {
        token.to_owned()
    };
    path.strip_prefix(prefix).map(str::to_owned)
}

/// `parseReviewGuideChange`: the change's files as `git diff --name-only -z`
/// lists them, and per-file hunks parsed from the patch.
pub(super) fn parse_review_guide_change(name_only: &str, patch: &str) -> ReviewGuideChange {
    static HUNK_HEADER_REGEX: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(HUNK_HEADER).expect("valid hunk header pattern"));
    let mut hunks: HashMap<String, FileHunks> = HashMap::new();
    let mut old_path: Option<String> = None;
    let mut current: Option<String> = None;
    let mut in_hunks = false;
    for line in patch.split('\n') {
        if line.starts_with("diff --git ") {
            old_path = None;
            current = None;
            in_hunks = false;
        } else if !in_hunks && line.starts_with("--- ") {
            old_path = header_path(line, "a/");
        } else if !in_hunks && line.starts_with("+++ ") {
            let path = header_path(line, "b/").or_else(|| old_path.clone());
            let Some(path) = path else { continue };
            hunks.entry(path.clone()).or_default();
            current = Some(path);
        } else if let Some(path) = current.as_ref() {
            let Some(captures) = HUNK_HEADER_REGEX.captures(line) else {
                continue;
            };
            in_hunks = true;
            let removed = hunk_range(&captures[1], captures.get(2).map(|m| m.as_str()));
            let added = hunk_range(&captures[3], captures.get(4).map(|m| m.as_str()));
            let entry = hunks.get_mut(path).expect("current hunk entry");
            if let Some(range) = removed {
                entry.old.push(range);
            }
            if let Some(range) = added {
                entry.new.push(range);
            }
        }
    }
    ReviewGuideChange {
        files: name_only
            .split('\0')
            .filter(|path| !path.is_empty())
            .map(str::to_owned)
            .collect(),
        hunks,
    }
}

fn hunk_range(start: &str, count: Option<&str>) -> Option<LineRange> {
    let start = start.parse::<u64>().ok()?;
    let lines = match count {
        None => 1,
        Some(count) => count.parse::<u64>().ok()?,
    };
    (lines != 0).then(|| LineRange {
        start,
        end: start.saturating_add(lines - 1),
    })
}

/// `unquoteGitPatchPath`: a name with or without its quotes, its escapes
/// (named and octal bytes) undone.
fn unquote_git_patch_path(token: &str) -> String {
    let body = if token.len() >= 2 && token.starts_with('"') && token.ends_with('"') {
        &token[1..token.len() - 1]
    } else {
        token
    };
    if !body.contains('\\') {
        return body.to_owned();
    }
    let mut bytes = Vec::with_capacity(body.len());
    let chars: Vec<char> = body.chars().collect();
    let mut at = 0;
    while at < chars.len() {
        let c = chars[at];
        if c != '\\' {
            let mut buffer = [0u8; 4];
            bytes.extend_from_slice(c.encode_utf8(&mut buffer).as_bytes());
            at += 1;
            continue;
        }
        let Some(&escaped) = chars.get(at + 1) else {
            bytes.push(b'\\');
            break;
        };
        let named = match escaped {
            '"' => Some(0x22),
            '\\' => Some(0x5c),
            'a' => Some(0x07),
            'b' => Some(0x08),
            'f' => Some(0x0c),
            'n' => Some(0x0a),
            'r' => Some(0x0d),
            't' => Some(0x09),
            'v' => Some(0x0b),
            _ => None,
        };
        if let Some(byte) = named {
            bytes.push(byte);
            at += 2;
            continue;
        }
        let octal: String = chars[at + 1..(at + 4).min(chars.len())].iter().collect();
        if octal.len() == 3 && octal.chars().all(|c| ('0'..='7').contains(&c)) {
            bytes.push(u8::from_str_radix(&octal, 8).unwrap_or(0));
            at += 4;
            continue;
        }
        let mut buffer = [0u8; 4];
        bytes.extend_from_slice(escaped.encode_utf8(&mut buffer).as_bytes());
        at += 2;
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

#[derive(Clone)]
struct Excerpt {
    path: String,
    side: String,
    start: u64,
    end: u64,
    caption: String,
    value: Map<String, Value>,
    write_caption: bool,
}

impl Excerpt {
    fn from_value(value: &Value) -> Option<Self> {
        let map = value.as_object()?;
        let path = map.get("path")?.as_str()?;
        if path.is_empty() {
            return None;
        }
        let side = map.get("side")?.as_str()?.to_owned();
        let start = map.get("start")?.as_u64()?;
        let end = map.get("end")?.as_u64()?;
        let caption = map
            .get("caption")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        Some(Self {
            path: path.to_owned(),
            side,
            start,
            end,
            caption,
            value: map.clone(),
            write_caption: false,
        })
    }

    fn into_value(mut self) -> Value {
        self.value.insert("start".into(), json!(self.start));
        self.value.insert("end".into(), json!(self.end));
        if self.write_caption {
            self.value.insert("caption".into(), json!(self.caption));
        }
        Value::Object(self.value)
    }
}

fn clamp_excerpt(excerpt: &Excerpt, change: &ReviewGuideChange) -> Option<Excerpt> {
    let start = excerpt.start.min(excerpt.end);
    let end = excerpt.start.max(excerpt.end);
    let ranges = match excerpt.side.as_str() {
        "new" => &change.hunks.get(&excerpt.path)?.new,
        "old" => &change.hunks.get(&excerpt.path)?.old,
        _ => return None,
    };
    let mut overlapping = ranges
        .iter()
        .filter(|hunk| hunk.start <= end && start <= hunk.end);
    let first = *overlapping.next()?;
    let last = overlapping.next_back().unwrap_or(&first);
    let mut clamped = excerpt.clone();
    clamped.start = start.max(first.start);
    clamped.end = end.min(last.end);
    Some(clamped)
}

fn touches(left: &Excerpt, right: &Excerpt) -> bool {
    left.path == right.path
        && left.side == right.side
        && left.start <= right.end.saturating_add(1)
        && right.start <= left.end.saturating_add(1)
}

fn merge_excerpts(excerpts: Vec<Excerpt>) -> Vec<Excerpt> {
    let mut merged: Vec<Excerpt> = Vec::new();
    for excerpt in excerpts {
        let group: Vec<usize> = merged
            .iter()
            .enumerate()
            .filter(|(_, other)| touches(other, &excerpt))
            .map(|(index, _)| index)
            .collect();
        let Some(&first_index) = group.first() else {
            merged.push(excerpt);
            continue;
        };
        let mut start = excerpt.start;
        let mut end = excerpt.end;
        for index in &group {
            let other = &merged[*index];
            start = start.min(other.start);
            end = end.max(other.end);
        }
        let caption = group
            .iter()
            .map(|index| &merged[*index])
            .find(|other| !other.caption.is_empty())
            .map(|other| other.caption.clone())
            .unwrap_or_else(|| excerpt.caption.clone());
        let mut combined = merged[first_index].clone();
        combined.start = start;
        combined.end = end;
        combined.caption = caption;
        combined.write_caption = true;
        let mut next = Vec::with_capacity(merged.len());
        for (index, other) in merged.into_iter().enumerate() {
            if index == first_index {
                next.push(combined.clone());
            } else if !touches(&other, &excerpt) {
                next.push(other);
            }
        }
        merged = next;
    }
    merged
        .into_iter()
        .map(|mut excerpt| {
            excerpt.end = excerpt
                .end
                .min(excerpt.start.saturating_add(MAX_EXCERPT_LINES - 1));
            excerpt
        })
        .collect()
}

/// `normalizeReviewGuide`: keeps stops with titles, clamps excerpts to changed
/// lines, merges and caps them, removes unplaced files from stops, drops notes
/// outside their stop's excerpts, and adds a closing stop for changed files the
/// tour does not otherwise cover.
pub(super) fn normalize_review_guide(guide: &Value, change: &ReviewGuideChange) -> Value {
    let Some(guide_object) = guide.as_object() else {
        return guide.clone();
    };
    let changed: HashSet<&str> = change.files.iter().map(String::as_str).collect();
    let mut shaped = Vec::new();
    if let Some(stops) = guide_object.get("stops").and_then(Value::as_array) {
        for stop in stops {
            if let Some(stop) = normalize_stop(stop, change, &changed) {
                shaped.push(stop);
            }
        }
    }
    let mut placed: HashSet<String> = HashSet::new();
    for stop in &shaped {
        if let Some(excerpts) = stop["excerpts"].as_array() {
            for excerpt in excerpts {
                if let Some(path) = excerpt["path"].as_str() {
                    placed.insert(path.to_owned());
                }
            }
        }
    }
    let mut stops = Vec::with_capacity(shaped.len() + 1);
    for mut stop in shaped {
        let files = stop["files"].as_array().cloned().unwrap_or_default();
        let kept: Vec<Value> = files
            .into_iter()
            .filter(|file| {
                file["path"]
                    .as_str()
                    .is_some_and(|path| !placed.contains(path))
            })
            .collect();
        for file in &kept {
            if let Some(path) = file["path"].as_str() {
                placed.insert(path.to_owned());
            }
        }
        if let Some(object) = stop.as_object_mut() {
            object.insert("files".into(), Value::Array(kept));
        }
        stops.push(stop);
    }
    let unplaced: Vec<String> = change
        .files
        .iter()
        .filter(|path| !placed.contains(path.as_str()))
        .cloned()
        .collect();
    if !unplaced.is_empty() {
        let files: Vec<Value> = unplaced
            .into_iter()
            .map(|path| json!({"path": path}))
            .collect();
        stops.push(json!({
            "title": "Other files",
            "summary": "Changed files the tour does not otherwise cover.",
            "attention": Value::Null,
            "excerpts": [],
            "files": files,
            "notes": [],
            "questions": [],
        }));
    }
    let mut result = guide_object.clone();
    result.insert("stops".into(), Value::Array(stops));
    Value::Object(result)
}

fn normalize_stop(
    stop: &Value,
    change: &ReviewGuideChange,
    changed: &HashSet<&str>,
) -> Option<Value> {
    let object = stop.as_object()?;
    let title = object.get("title")?.as_str()?;
    if title.trim().is_empty() {
        return None;
    }
    let excerpts = object
        .get("excerpts")
        .and_then(Value::as_array)
        .map(|excerpts| {
            excerpts
                .iter()
                .filter_map(Excerpt::from_value)
                .filter(|excerpt| changed.contains(excerpt.path.as_str()))
                .filter_map(|excerpt| clamp_excerpt(&excerpt, change))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let excerpts = merge_excerpts(excerpts);
    let attention = match object.get("attention") {
        None | Some(Value::Null) => Value::Null,
        Some(value) => {
            let keep = value
                .get("note")
                .and_then(Value::as_str)
                .is_some_and(|note| !note.trim().is_empty());
            if keep {
                value.clone()
            } else {
                Value::Null
            }
        }
    };
    let files = object
        .get("files")
        .and_then(Value::as_array)
        .map(|files| {
            files
                .iter()
                .filter_map(|file| {
                    let map = file.as_object()?;
                    let path = map.get("path")?.as_str()?;
                    changed.contains(path).then(|| {
                        let mut file = Map::new();
                        file.insert("path".into(), json!(path));
                        if let Some(note) = map
                            .get("note")
                            .and_then(Value::as_str)
                            .filter(|note| !note.trim().is_empty())
                        {
                            file.insert("note".into(), json!(note));
                        }
                        Value::Object(file)
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let notes = object
        .get("notes")
        .and_then(Value::as_array)
        .map(|notes| {
            notes
                .iter()
                .filter(|note| {
                    let Some(note) = note.as_object() else {
                        return false;
                    };
                    let titled = note
                        .get("title")
                        .and_then(Value::as_str)
                        .is_some_and(|title| !title.trim().is_empty());
                    if !titled {
                        return false;
                    }
                    let Some(path) = note.get("path").and_then(Value::as_str) else {
                        return false;
                    };
                    let Some(line) = note.get("line").and_then(Value::as_u64) else {
                        return false;
                    };
                    excerpts.iter().any(|excerpt| {
                        excerpt.path == path && excerpt.start <= line && line <= excerpt.end
                    })
                })
                .cloned()
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let questions = object
        .get("questions")
        .and_then(Value::as_array)
        .map(|questions| {
            questions
                .iter()
                .filter(|question| {
                    question
                        .as_str()
                        .is_some_and(|question| !question.trim().is_empty())
                })
                .cloned()
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let mut out = object.clone();
    out.insert("attention".into(), attention);
    out.insert(
        "excerpts".into(),
        Value::Array(excerpts.into_iter().map(Excerpt::into_value).collect()),
    );
    out.insert("files".into(), Value::Array(files));
    out.insert("notes".into(), Value::Array(notes));
    out.insert("questions".into(), Value::Array(questions));
    Some(Value::Object(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(start: u64, end: u64) -> LineRange {
        LineRange { start, end }
    }

    fn merge(base: Value, overrides: Value) -> Value {
        let mut base = base;
        for (key, value) in overrides.as_object().into_iter().flatten() {
            base[key] = value.clone();
        }
        base
    }

    fn stop(overrides: Value) -> Value {
        merge(
            json!({
                "title": "Stop",
                "summary": "",
                "attention": null,
                "excerpts": [],
                "files": [],
                "notes": [],
                "questions": [],
            }),
            overrides,
        )
    }

    fn guide(overrides: Value) -> Value {
        merge(json!({"stops": []}), overrides)
    }

    fn excerpt(path: &str, start: u64, end: u64, side: &str) -> Value {
        json!({"path": path, "side": side, "start": start, "end": end, "caption": ""})
    }

    fn upstream_change() -> ReviewGuideChange {
        let patch = [
            "diff --git a/src/a.ts b/src/a.ts",
            "index 1111111..2222222 100644",
            "--- a/src/a.ts",
            "+++ b/src/a.ts",
            "@@ -9,0 +10,5 @@ export const x = 1;",
            "+added",
            "@@ -30 +34,0 @@ function y() {",
            "-removed",
            "@@ -35,0 +40,20 @@",
            "+added",
            "diff --git a/src/gone.ts b/src/gone.ts",
            "deleted file mode 100644",
            "--- a/src/gone.ts",
            "+++ /dev/null",
            "@@ -1,20 +0,0 @@",
            "-removed",
            "diff --git a/docs/readme.md b/docs/readme.md",
            "--- a/docs/readme.md",
            "+++ b/docs/readme.md",
            "@@ -2,0 +3 @@",
            "+added",
            "",
        ]
        .join("\n");
        parse_review_guide_change("src/a.ts\0src/gone.ts\0docs/readme.md\0", &patch)
    }

    #[test]
    fn parses_each_sides_hunks_and_keys_a_deleted_file_by_its_old_path() {
        let change = upstream_change();
        assert_eq!(
            change.files,
            vec!["src/a.ts", "src/gone.ts", "docs/readme.md"]
        );
        assert_eq!(
            change.hunks.get("src/a.ts"),
            Some(&FileHunks {
                new: vec![range(10, 14), range(40, 59)],
                old: vec![range(30, 30)],
            })
        );
        assert_eq!(
            change.hunks.get("src/gone.ts"),
            Some(&FileHunks {
                new: vec![],
                old: vec![range(1, 20)],
            })
        );
        assert_eq!(
            change.hunks.get("docs/readme.md"),
            Some(&FileHunks {
                new: vec![range(3, 3)],
                old: vec![],
            })
        );
    }

    #[test]
    fn header_paths_unquote_git_names_and_drop_timestamps() {
        assert_eq!(
            header_path("+++ \"b/sp ace\\tq.rs\"\t2026-01-01 00:00:00", "b/"),
            Some("sp ace\tq.rs".to_owned())
        );
        assert_eq!(
            header_path("--- a/with space\t2026-01-01", "a/"),
            Some("with space".to_owned())
        );
        assert_eq!(header_path("--- /dev/null", "a/"), None);
        assert_eq!(header_path("--- b/other", "a/"), None);
    }

    #[test]
    fn normalizes_excerpts_like_the_reference() {
        let change = upstream_change();
        let result = normalize_review_guide(
            &guide(json!({
                "stops": [stop(json!({
                    "excerpts": [
                        excerpt("src/a.ts", 5, 12, "new"),
                        excerpt("src/a.ts", 13, 14, "new"),
                        excerpt("src/a.ts", 38, 80, "new"),
                        excerpt("src/a.ts", 20, 25, "new"),
                        excerpt("src/gone.ts", 2, 8, "old"),
                    ],
                    "files": [{"path": "docs/readme.md", "note": ""}],
                }))]
            })),
            &change,
        );
        assert_eq!(
            result["stops"][0]["excerpts"],
            json!([
                excerpt("src/a.ts", 10, 14, "new"),
                excerpt("src/a.ts", 40, 59, "new"),
                excerpt("src/gone.ts", 2, 8, "old"),
            ])
        );
        assert_eq!(
            result["stops"][0]["files"],
            json!([{"path": "docs/readme.md"}])
        );
        assert_eq!(result["stops"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn adds_a_closing_stop_for_changed_files_the_tour_left_out() {
        let change = upstream_change();
        let result = normalize_review_guide(
            &guide(json!({
                "stops": [stop(json!({
                    "excerpts": [excerpt("src/a.ts", 10, 12, "new")],
                }))]
            })),
            &change,
        );
        assert_eq!(
            result["stops"].as_array().unwrap().last().unwrap(),
            &json!({
                "title": "Other files",
                "summary": "Changed files the tour does not otherwise cover.",
                "attention": null,
                "excerpts": [],
                "files": [{"path": "src/gone.ts"}, {"path": "docs/readme.md"}],
                "notes": [],
                "questions": [],
            })
        );
    }

    #[test]
    fn merges_bridging_excerpts_and_caps_them_at_25_lines() {
        let change = ReviewGuideChange {
            files: vec!["src/a.ts".into()],
            hunks: HashMap::from([(
                "src/a.ts".into(),
                FileHunks {
                    new: vec![range(1, 80)],
                    old: vec![],
                },
            )]),
        };
        let result = normalize_review_guide(
            &guide(json!({
                "stops": [stop(json!({
                    "excerpts": [
                        excerpt("src/a.ts", 2, 3, "new"),
                        excerpt("src/a.ts", 10, 12, "new"),
                        excerpt("src/a.ts", 4, 9, "new"),
                        excerpt("src/a.ts", 50, 90, "new"),
                    ],
                }))]
            })),
            &change,
        );
        assert_eq!(
            result["stops"][0]["excerpts"],
            json!([
                excerpt("src/a.ts", 2, 12, "new"),
                excerpt("src/a.ts", 50, 74, "new"),
            ])
        );
    }

    #[test]
    fn keeps_notes_attention_questions_and_files_only_where_they_apply() {
        let change = ReviewGuideChange {
            files: vec!["src/a.ts".into(), "src/b.ts".into()],
            hunks: HashMap::from([(
                "src/a.ts".into(),
                FileHunks {
                    new: vec![range(10, 14)],
                    old: vec![],
                },
            )]),
        };
        let note = |path: &str, line: u64, title: &str| json!({"path": path, "line": line, "title": title, "body": ""});
        let result = normalize_review_guide(
            &guide(json!({
                "stops": [
                    stop(json!({
                        "title": " Read this ",
                        "attention": {"kind": "risk", "note": "  "},
                        "excerpts": [excerpt("src/a.ts", 10, 14, "new")],
                        "files": [
                            {"path": "src/a.ts"},
                            {"path": "src/b.ts", "note": "  "},
                            {"path": "src/missing.ts", "note": "x"},
                        ],
                        "notes": [
                            note("src/a.ts", 10, "first"),
                            note("src/a.ts", 14, "last"),
                            note("src/a.ts", 15, "outside"),
                            note("src/a.ts", 12, "   "),
                            note("src/b.ts", 12, "wrong file"),
                        ],
                        "questions": [" Why? ", "   "]
                    })),
                    stop(json!({
                        "title": "  ",
                        "excerpts": [excerpt("src/a.ts", 10, 12, "new")]
                    })),
                ]
            })),
            &change,
        );
        let stops = result["stops"].as_array().unwrap();
        assert_eq!(stops.len(), 1);
        assert_eq!(stops[0]["title"], " Read this ");
        assert_eq!(stops[0]["attention"], Value::Null);
        assert_eq!(stops[0]["files"], json!([{"path": "src/b.ts"}]));
        assert_eq!(
            stops[0]["notes"],
            json!([note("src/a.ts", 10, "first"), note("src/a.ts", 14, "last")])
        );
        assert_eq!(stops[0]["questions"], json!([" Why? "]));
    }

    #[test]
    fn later_excerpts_claim_files_before_earlier_stops_keep_them() {
        let change = ReviewGuideChange {
            files: vec!["src/b.ts".into()],
            hunks: HashMap::from([(
                "src/b.ts".into(),
                FileHunks {
                    new: vec![range(1, 5)],
                    old: vec![],
                },
            )]),
        };
        let result = normalize_review_guide(
            &guide(json!({
                "stops": [
                    stop(json!({"files": [{"path": "src/b.ts"}]})),
                    stop(json!({
                        "excerpts": [excerpt("src/b.ts", 1, 3, "new")]
                    })),
                ]
            })),
            &change,
        );
        assert_eq!(result["stops"][0]["files"], json!([]));
        assert_eq!(
            result["stops"][1]["excerpts"],
            json!([excerpt("src/b.ts", 1, 3, "new")])
        );
    }
}

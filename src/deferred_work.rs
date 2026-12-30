//! Deferred work (`acceptDeferredWork`, `deferWork=1`): in a finished run, a long stretch of
//! completed tool work is folded into its first row, which carries a `deferredWork` cursor to the
//! rest (`deferWorkHistoryRows`, `getThreadSnapshotWindow`'s `deferred_work`); a `view=work`
//! history page reads the folded rows back (`selectDeferredWorkPage`).
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

/// `DEFERRED_WORK_ITEM_TYPES`: the tool work that folds (and that the conversation index skips).
pub(crate) const DEFERRED_WORK_TYPES: [&str; 6] = [
    "command_execution",
    "reasoning",
    "file_change",
    "file_search",
    "web_search",
    "dynamic_tool",
];
/// `THREAD_HISTORY_INLINE_WORK_ITEM_LIMIT`: a group folds when it has more rows than this.
pub(crate) const INLINE_WORK_ITEM_LIMIT: usize = 150;

/// `isInlineWorkOutput` for a `dynamic_tool` item's stored JSON.
pub(crate) fn inline_work_output(item: &Value, payload: &str) -> bool {
    if item["type"] != "dynamic_tool" {
        return false;
    }
    if item["toolName"] == "execute"
        && crate::wire_items::compact_output(&item["output"])
            .is_some_and(|out| out["isError"] != true && out["homeWidgetId"].is_string())
    {
        return true;
    }
    let lower = payload.to_lowercase();
    if [
        "htmlrender",
        "t3mcpapp",
        "\"viewedimagepath\"",
        "sentmessage",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
    {
        return true;
    }
    let Some(start) = lower.find("\"toolname\":\"") else {
        return false;
    };
    let rest = &lower[start + "\"toolname\":\"".len()..];
    static TOOL: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    TOOL.get_or_init(|| {
        regex::Regex::new(r#"(?s)(?:delegate.task|send.to.user|t3.widget.set)""#).expect("pattern")
    })
    .is_match(rest)
}

fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value[key].as_str()
}

fn item(row: &Value) -> &Value {
    &row["item"]
}

/// A fold group: its rows' thread, run, segment (user messages before it in the run) and attempt.
type GroupKey = (String, String, usize, String);

/// What folding reads of a thread besides its rows: its runs' statuses, each item's attempt (the
/// newest attempt of its run whose root is the item's node's root), and the items as stored.
#[derive(Debug)]
pub(crate) struct WorkContext<'a> {
    run_status: HashMap<&'a str, &'a str>,
    node_root: HashMap<&'a str, &'a str>,
    attempts: HashMap<(&'a str, &'a str), (i64, &'a Value)>,
    stored: HashMap<&'a str, &'a Value>,
    runs: &'a [Value],
}

impl<'a> WorkContext<'a> {
    /// From a whole projection and every one of its turn items as stored.
    pub(crate) fn of(projection: &'a Value, stored: &'a [Value]) -> Self {
        let array = |key: &str| projection[key].as_array().map_or(&[][..], Vec::as_slice);
        let mut attempts: HashMap<(&str, &str), (i64, &Value)> = HashMap::new();
        for attempt in array("attempts") {
            let (Some(run), Some(root)) = (text(attempt, "runId"), text(attempt, "rootNodeId"))
            else {
                continue;
            };
            let ordinal = attempt["attemptOrdinal"].as_i64().unwrap_or_default();
            let entry = attempts.entry((run, root)).or_insert((ordinal, attempt));
            if ordinal > entry.0 {
                *entry = (ordinal, attempt);
            }
        }
        WorkContext {
            run_status: array("runs")
                .iter()
                .filter_map(|run| Some((text(run, "id")?, text(run, "status")?)))
                .collect(),
            node_root: array("nodes")
                .iter()
                .filter_map(|node| Some((text(node, "id")?, text(node, "rootNodeId")?)))
                .collect(),
            attempts,
            stored: stored
                .iter()
                .filter_map(|item| Some((text(item, "id")?, item)))
                .collect(),
            runs: array("runs"),
        }
    }

    /// The item's attempt.
    fn attempt(&self, item: &Value) -> Option<&'a Value> {
        let run = text(item, "runId")?;
        let node = text(item, "nodeId")?;
        let root = self.node_root.get(node).copied().unwrap_or(node);
        self.attempts.get(&(run, root)).map(|(_, attempt)| *attempt)
    }

    fn attempt_id(&self, item: &Value) -> Option<&'a str> {
        self.attempt(item).and_then(|attempt| text(attempt, "id"))
    }

    /// `persistentOutput`: a tool whose output stays inline (`inline_work_output`).
    fn persistent(&self, item: &Value) -> bool {
        let stored = text(item, "id")
            .and_then(|id| self.stored.get(id))
            .copied()
            .unwrap_or(item);
        inline_work_output(stored, &stored.to_string())
    }

    /// `isDeferrableWorkItem`.
    fn deferrable(&self, item: &Value) -> bool {
        item["status"] == "completed"
            && !self.persistent(item)
            && text(item, "type").is_some_and(|kind| DEFERRED_WORK_TYPES.contains(&kind))
    }

    /// `isFoldableWorkItem`: deferrable work of a finished run or a superseded attempt.
    fn foldable(&self, item: &Value) -> bool {
        let Some(run) = text(item, "runId") else {
            return false;
        };
        (self.run_status.get(run) == Some(&"completed")
            || self
                .attempt(item)
                .is_some_and(|attempt| attempt["status"] == "superseded"))
            && self.deferrable(item)
    }

    /// The runs a stop or a run-level failure blocks from folding, among `items`.
    pub(crate) fn blocked<'b>(items: impl IntoIterator<Item = &'b Value>) -> HashSet<String> {
        items
            .into_iter()
            .filter(|item| {
                matches!(
                    text(item, "type"),
                    Some("run_interrupt_request" | "run_interrupt_result")
                ) || (item["type"] == "error"
                    && item["status"] == "failed"
                    && item["parentItemId"].is_null())
            })
            .filter_map(|item| text(item, "runId").map(str::to_owned))
            .collect()
    }

    /// The runs whose stored items block them from folding.
    pub(crate) fn blocked_stored(&self) -> HashSet<String> {
        Self::blocked(self.stored.values().copied())
    }

    /// `deferWorkHistoryRows`: `rows` (timeline rows, oldest first) with each group of more than
    /// `INLINE_WORK_ITEM_LIMIT` foldable rows of one run, segment (the user messages before it in
    /// its run) and attempt folded into its first row, which carries `deferredWork`.
    pub(crate) fn fold(&self, rows: &[Value], blocked: &HashSet<String>) -> Vec<Value> {
        let mut segments: HashMap<&str, usize> = HashMap::new();
        let mut groups: Vec<(GroupKey, Vec<usize>)> = Vec::new();
        let mut group_of: HashMap<GroupKey, usize> = HashMap::new();
        for (index, row) in rows.iter().enumerate() {
            let item = item(row);
            let Some(run) = text(item, "runId") else {
                continue;
            };
            if item["type"] == "user_message" {
                *segments.entry(run).or_default() += 1;
            }
            if blocked.contains(run) || !self.foldable(item) {
                continue;
            }
            let key = (
                text(row, "sourceThreadId").unwrap_or_default().to_owned(),
                run.to_owned(),
                segments.get(run).copied().unwrap_or_default(),
                self.attempt_id(item).unwrap_or_default().to_owned(),
            );
            let slot = *group_of.entry(key.clone()).or_insert_with(|| {
                groups.push((key, Vec::new()));
                groups.len() - 1
            });
            groups[slot].1.push(index);
        }
        let mut omitted: HashSet<usize> = HashSet::new();
        let mut anchors: HashMap<usize, Value> = HashMap::new();
        for (_, group) in &groups {
            if group.len() <= INLINE_WORK_ITEM_LIMIT {
                continue;
            }
            let last = &rows[*group.last().expect("a group")];
            let at = item(last)["ordinal"]
                .as_i64()
                .unwrap_or_else(|| last["position"].as_i64().unwrap_or_default());
            omitted.extend(group[1..].iter().copied());
            anchors.insert(
                group[0],
                deferred_work(
                    text(last, "sourceThreadId").unwrap_or_default(),
                    text(last, "sourceItemId").unwrap_or_default(),
                    at,
                    group.len(),
                ),
            );
        }
        rows.iter()
            .enumerate()
            .filter(|(index, _)| !omitted.contains(index))
            .map(|(index, row)| match anchors.remove(&index) {
                Some(work) => {
                    let mut row = row.clone();
                    row["item"] = self.anchor(item(&row), work);
                    row
                }
                None => row.clone(),
            })
            .collect()
    }

    /// The wire item of a folded group's first row, `deferredWork` on its stored item before the
    /// wire projection drops output, as the reference adds it.
    pub(crate) fn anchor(&self, item: &Value, work: Value) -> Value {
        let mut stored = text(item, "id")
            .and_then(|id| self.stored.get(id))
            .map_or_else(|| item.clone(), |stored| (*stored).clone());
        stored["deferredWork"] = work;
        crate::wire_items::wire_item(&stored)
    }

    /// `selectDeferredWorkPage`'s rows: the rows from `start` (the group's first row) to `end` of
    /// the anchor's run and attempt that defer.
    pub(crate) fn work_rows(&self, rows: &[Value], start: usize, end: usize) -> Vec<Value> {
        let anchor = &rows[start];
        let run = item(anchor)["runId"].clone();
        let attempt = self.attempt_id(item(anchor));
        rows[start..end]
            .iter()
            .filter(|row| {
                row["sourceThreadId"] == anchor["sourceThreadId"]
                    && item(row)["runId"] == run
                    && self.attempt_id(item(row)) == attempt
                    && self.deferrable(item(row))
            })
            .cloned()
            .collect()
    }

    /// The oldest live run with no superseded attempt (`live_run`), and its stored items' ordinals.
    pub(crate) fn live_run_ordinals(&self, attempts: &[Value]) -> Vec<i64> {
        let superseded: HashSet<&str> = attempts
            .iter()
            .filter(|attempt| attempt["status"] == "superseded")
            .filter_map(|attempt| text(attempt, "runId"))
            .collect();
        let live = self
            .runs
            .iter()
            .filter(|run| {
                matches!(
                    text(run, "status"),
                    Some("queued" | "preparing" | "starting" | "running" | "waiting")
                ) && text(run, "id").is_some_and(|id| !superseded.contains(id))
            })
            .min_by_key(|run| run["ordinal"].as_i64());
        let Some(live) = live.and_then(|run| text(run, "id")) else {
            return Vec::new();
        };
        self.stored
            .values()
            .filter(|item| text(item, "runId") == Some(live))
            .filter_map(|item| item["ordinal"].as_i64())
            .collect()
    }
}

/// A folded group's `deferredWork`: an inclusive cursor to its last row, and its size.
pub(crate) fn deferred_work(
    thread_id: &str,
    last_item_id: &str,
    last_ordinal: i64,
    count: usize,
) -> Value {
    json!({
        "cursor": crate::thread_history::encode_inclusive_cursor(0, thread_id, last_item_id, last_ordinal),
        "itemCount": count,
        "lastOrdinal": last_ordinal,
    })
}

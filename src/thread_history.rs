//! Thread history windows and pages, as the reference's `orchestration-v2/threadHistoryPaging.ts`
//! selects them: a bounded snapshot keeps the newest window of a thread's timeline and hands out
//! a cursor to the turns before it, and each history page reads the window before a cursor.
//!
//! A window that holds a user turn stops at `max_user_turns` user turns (150 raw turn starts)
//! or `max_turn_items` rows; any other window, such as an agent-driven thread or the inside of
//! one very long turn, stops at `max_items` rows. Every window also stops at its byte budget, and
//! always admits at least one row so that an oversized item cannot stall paging.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};

/// `THREAD_HISTORY_PAGE_POLICY` and friends.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Policy {
    pub max_user_turns: Option<usize>,
    pub max_items: usize,
    pub max_turn_items: usize,
    pub max_raw_turns: usize,
    pub max_encoded_bytes: usize,
    pub trim_unmatched_turn: bool,
}

pub(crate) const PAGE_POLICY: Policy = Policy {
    max_user_turns: Some(10),
    max_items: 75,
    max_turn_items: 500,
    max_raw_turns: 150,
    max_encoded_bytes: 1_048_576,
    trim_unmatched_turn: true,
};
/// `OLDER_THREAD_USER_TURN_LIMIT`: older pages allow forty user turns.
const OLDER_USER_TURN_LIMIT: usize = 40;
const OLDER_PAGE_POLICY: Policy = Policy {
    max_user_turns: Some(OLDER_USER_TURN_LIMIT),
    max_items: 150,
    max_turn_items: 1_000,
    max_raw_turns: 300,
    max_encoded_bytes: 2 * 1_048_576,
    trim_unmatched_turn: false,
};
/// `THREAD_HISTORY_JUMP_PAGE_POLICY`: a page jumping back to `throughEntryId`.
const JUMP_PAGE_POLICY: Policy = Policy {
    max_user_turns: None,
    max_items: 4_000,
    max_turn_items: 4_000,
    max_raw_turns: usize::MAX,
    max_encoded_bytes: 8 * 1_048_576,
    trim_unmatched_turn: false,
};
const CURSOR_MAX_LENGTH: usize = 4_096;

/// `ThreadHistoryCursorPayload`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Cursor {
    pub seq: u64,
    pub st: String,
    pub si: String,
    pub p: u64,
    pub o: Option<u64>,
    pub inclusive: bool,
}

/// `encodeThreadHistoryCursor`: the payload as compact JSON, base64url without padding.
pub(crate) fn encode_cursor(seq: u64, st: &str, si: &str, p: u64, ordinal: Option<u64>) -> String {
    let mut payload = json!({"v":1,"seq":seq,"st":st,"si":si,"p":p});
    if let Some(o) = ordinal {
        payload["o"] = json!(o);
    }
    URL_SAFE_NO_PAD.encode(payload.to_string())
}

/// An inclusive cursor (`inclusive: true`): a deferred work group's, at its last row's ordinal.
pub(crate) fn encode_inclusive_cursor(seq: u64, st: &str, si: &str, p: i64) -> String {
    URL_SAFE_NO_PAD
        .encode(json!({"v":1,"seq":seq,"st":st,"si":si,"p":p,"inclusive":true}).to_string())
}

/// `decodeThreadHistoryCursor`, or `None` for one the reference refuses.
pub(crate) fn decode_cursor(cursor: &str) -> Option<Cursor> {
    if cursor.is_empty() || cursor.len() > CURSOR_MAX_LENGTH {
        return None;
    }
    let bytes = URL_SAFE_NO_PAD.decode(cursor.trim_end_matches('=')).ok()?;
    let value: Value = serde_json::from_slice(&bytes).ok()?;
    let text = |key: &str| {
        value[key]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    if value["v"] != 1 {
        return None;
    }
    let o = match value.get("o") {
        None => None,
        Some(v) => Some(v.as_u64()?),
    };
    let inclusive = match value.get("inclusive") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return None,
    };
    Some(Cursor {
        seq: value["seq"].as_u64()?,
        st: text("st")?,
        si: text("si")?,
        p: value["p"].as_u64()?,
        o,
        inclusive,
    })
}

fn bytes_of(value: &Value) -> usize {
    value.to_string().len()
}

fn item(row: &Value) -> &Value {
    &row["item"]
}

fn position(row: &Value) -> u64 {
    row["position"].as_u64().unwrap_or(0)
}

fn is_turn_start(item: &Value) -> bool {
    item["type"] == "user_message"
        && matches!(
            item["inputIntent"].as_str(),
            Some("turn_start" | "queued_turn")
        )
}

/// `isThreadHistoryUserTurn`.
fn is_user_turn(item: &Value) -> bool {
    is_turn_start(item) && item["createdBy"] == "user"
}

/// `threadHistoryTurnStarts`: notifications start wake turns when they are the run's first input.
fn turn_starts(items: &[&Value]) -> Vec<bool> {
    let mut started: HashSet<String> = HashSet::new();
    items
        .iter()
        .map(|item| {
            let kind = item["type"].as_str().unwrap_or_default();
            if kind != "user_message" && kind != "notification" {
                return false;
            }
            let run = item["runId"].as_str();
            let first_input = run.is_some_and(|run| !started.contains(run));
            if let Some(run) = run {
                started.insert(run.to_owned());
            }
            if kind == "notification" {
                first_input
            } else {
                is_turn_start(item)
            }
        })
        .collect()
}

fn renumber(rows: &mut [Value]) {
    for (index, row) in rows.iter_mut().enumerate() {
        row["position"] = json!(index);
    }
}

/// `selectOlderTimelinePage`: the newest rows before `end`, within `policy`. The rows keep their
/// positions in `rows`; the caller renumbers them.
fn select_older(
    rows: &[Value],
    end: usize,
    seq: u64,
    policy: Policy,
    row_cost: &dyn Fn(&Value) -> usize,
) -> (Vec<Value>, Option<String>, bool) {
    let end = end.min(rows.len());
    if end == 0 {
        return (Vec::new(), None, false);
    }
    let candidates: Vec<&Value> = rows[..end].iter().map(item).collect();
    let starts = turn_starts(&candidates);
    let turn_limit = if candidates.iter().any(|item| is_user_turn(item)) {
        policy.max_user_turns
    } else {
        None
    };
    let max_items = if turn_limit.is_none() {
        policy.max_items
    } else {
        policy.max_turn_items
    };
    let mut selected: Vec<&Value> = Vec::new();
    let (mut bytes, mut user_turns, mut raw_turns) = (0usize, 0usize, 0usize);
    for index in (0..end).rev() {
        let row = &rows[index];
        if !selected.is_empty()
            && (selected.len() >= max_items
                || turn_limit
                    .is_some_and(|limit| user_turns >= limit || raw_turns >= policy.max_raw_turns))
        {
            break;
        }
        let cost = row_cost(row);
        if !selected.is_empty() && bytes + cost > policy.max_encoded_bytes {
            break;
        }
        selected.push(row);
        bytes += cost;
        if is_user_turn(item(row)) {
            user_turns += 1;
        }
        if starts[index] {
            raw_turns += 1;
        }
    }
    // Inside a turn longer than a cold-open window, no selected row starts a user turn.
    // The snapshot query uses `max_items` there, so cold-open selection trims to match.
    if user_turns == 0 && policy.trim_unmatched_turn {
        selected.truncate(policy.max_items);
    }
    selected.reverse();
    let oldest = selected.first().copied();
    let oldest_index = oldest.and_then(|oldest| {
        rows.iter().position(|row| {
            row["sourceThreadId"] == oldest["sourceThreadId"]
                && row["sourceItemId"] == oldest["sourceItemId"]
        })
    });
    let has_more = oldest_index.is_some_and(|index| index > 0);
    let next_cursor = oldest.filter(|_| has_more).map(|oldest| {
        let ordinal = (oldest["visibility"] == "local")
            .then(|| item(oldest)["ordinal"].as_u64())
            .flatten();
        encode_cursor(
            seq,
            oldest["sourceThreadId"].as_str().unwrap_or_default(),
            oldest["sourceItemId"].as_str().unwrap_or_default(),
            position(oldest),
            ordinal,
        )
    });
    (
        selected.into_iter().cloned().collect(),
        next_cursor,
        has_more,
    )
}

/// `findCursorEndIndex`: where the rows before `cursor` end.
fn cursor_end(rows: &[Value], cursor: &Cursor) -> usize {
    if let Some(index) = rows.iter().position(|row| {
        row["sourceThreadId"].as_str() == Some(cursor.st.as_str())
            && row["sourceItemId"].as_str() == Some(cursor.si.as_str())
    }) {
        return index + usize::from(cursor.inclusive);
    }
    if let Some(ordinal) = cursor.o {
        return rows
            .iter()
            .position(|row| {
                row["visibility"] == "local"
                    && row["sourceThreadId"].as_str() == Some(cursor.st.as_str())
                    && item(row)["ordinal"].as_u64().is_some_and(|o| {
                        o > ordinal
                            || (o == ordinal
                                && row["sourceItemId"].as_str().unwrap_or_default()
                                    >= cursor.si.as_str())
                    })
            })
            .unwrap_or(rows.len());
    }
    rows.iter()
        .position(|row| {
            if cursor.inclusive {
                row["sourceThreadId"].as_str() == Some(cursor.st.as_str())
                    && item(row)["ordinal"]
                        .as_u64()
                        .unwrap_or_else(|| position(row))
                        > cursor.p
            } else {
                position(row) >= cursor.p
            }
        })
        .unwrap_or(rows.len())
}

/// `missingInterruptRequests`: a page that holds an interrupt result also carries the request
/// it answers, which clients need to read the result.
fn missing_interrupt_requests(rows: &[Value], page: &[Value]) -> Vec<Value> {
    let mut runs: HashSet<&str> = page
        .iter()
        .filter(|row| item(row)["type"] == "run_interrupt_result")
        .filter_map(|row| item(row)["runId"].as_str())
        .collect();
    for row in page {
        if item(row)["type"] == "run_interrupt_request" {
            if let Some(run) = item(row)["runId"].as_str() {
                runs.remove(run);
            }
        }
    }
    if runs.is_empty() {
        return Vec::new();
    }
    rows.iter()
        .filter(|row| {
            item(row)["type"] == "run_interrupt_request"
                && item(row)["runId"]
                    .as_str()
                    .is_some_and(|run| runs.contains(run))
        })
        .cloned()
        .collect()
}

fn default_row_cost(row: &Value) -> usize {
    bytes_of(row)
}

/// `isConversationHistoryItem`: anything but work rows.
fn is_conversation_item(item: &Value) -> bool {
    !matches!(
        item["type"].as_str(),
        Some("command_execution" | "reasoning" | "file_change" | "dynamic_tool")
    )
}

/// What a history page asks beyond its cursor.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct PageOptions<'a> {
    /// `throughEntryId`: widen the page until it reaches this entry (a message or item id).
    pub through_entry_id: Option<&'a str>,
    /// `view=conversation`: only conversation rows, once the history has a user turn.
    pub conversation_only: bool,
    /// `deferWork=1` (folded work) or `view=work` (a folded group's rows), with what folding
    /// reads of the thread.
    pub work: Option<(WorkMode, &'a crate::deferred_work::WorkContext<'a>)>,
}

/// How a history page treats deferred work.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum WorkMode {
    /// `deferWork=1`: long stretches of finished work fold into their first row.
    Deferred,
    /// `view=work`: the rows of one folded group, from its first row (`throughEntryId`).
    Work,
}

/// `olderHistoryPagePolicy`: older pages use `OLDER_PAGE_POLICY`, and a targeted page
/// uses `JUMP_PAGE_POLICY` so it reaches its entry.
fn older_policy(rows: &[Value], cursor: &Cursor, through_entry_id: Option<&str>) -> Policy {
    let policy = OLDER_PAGE_POLICY;
    let Some(target) = through_entry_id else {
        return policy;
    };
    let anchor = cursor_end(rows, cursor);
    let Some(index) = rows.iter().position(|row| {
        item(row)["messageId"]
            .as_str()
            .or_else(|| item(row)["id"].as_str())
            == Some(target)
    }) else {
        return policy;
    };
    if index >= anchor {
        return policy;
    }
    let turns = rows[index..anchor]
        .iter()
        .filter(|row| is_user_turn(item(row)))
        .count();
    let extra = usize::from(!is_user_turn(item(&rows[index])));
    Policy {
        max_user_turns: Some(turns + extra),
        ..JUMP_PAGE_POLICY
    }
}

/// `getThreadHistoryPage` (without deferred work): the page of `rows` (the thread's whole
/// visible timeline) before `cursor`, as `OrchestrationV2ThreadHistoryPage`. `None` for a cursor
/// the reference cannot read.
pub(crate) fn history_page(
    rows: &[Value],
    subagents: &[Value],
    thread_id: &str,
    cursor: &str,
    seq: u64,
    options: PageOptions<'_>,
) -> Option<Value> {
    let decoded = decode_cursor(cursor)?;
    let indexed: Vec<Value> = rows
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let mut row = row.clone();
            row["position"] = json!(index);
            row
        })
        .collect();
    let mut policy = older_policy(&indexed, &decoded, options.through_entry_id);
    let (items, page_cursor, page_more) = match options.work {
        None => {
            let end = cursor_end(&indexed, &decoded);
            select_older(&indexed, end, seq, policy, &|_| 0)
        }
        Some((WorkMode::Deferred, work)) => {
            let blocked = crate::deferred_work::WorkContext::blocked(indexed.iter().map(item));
            let folded = work.fold(&indexed, &blocked);
            // Folding can hide the cursor's row: the page ends at the first row kept from it on.
            let end = indexed
                .get(cursor_end(&indexed, &decoded))
                .and_then(|cursor_row| {
                    folded
                        .iter()
                        .position(|row| position(row) >= position(cursor_row))
                })
                .unwrap_or(folded.len());
            select_older(&folded, end, seq, policy, &|_| 0)
        }
        Some((WorkMode::Work, work)) => {
            // `selectDeferredWorkPage`: the group lies between its first row and the cursor.
            let end = cursor_end(&indexed, &decoded);
            let start = indexed.iter().position(|row| {
                options.through_entry_id.is_some()
                    && row["sourceItemId"].as_str() == options.through_entry_id
            })?;
            if start >= end {
                return None;
            }
            let rows = work.work_rows(&indexed, start, end);
            policy = OLDER_PAGE_POLICY;
            select_older(&rows, rows.len(), seq, policy, &|_| 0)
        }
    };
    // A conversation view drops work rows once the history up to the page has a user turn.
    let page_end = items.last().map_or(0, |row| position(row) as usize + 1);
    let has_user_turns = options.conversation_only
        && indexed[..page_end.min(indexed.len())]
            .iter()
            .any(|row| is_user_turn(item(row)));
    let items: Vec<Value> = if has_user_turns {
        items
            .into_iter()
            .filter(|row| is_conversation_item(item(row)))
            .collect()
    } else {
        items
    };
    // The rows again within the byte budget, as the reference bounds what it read.
    let (bounded, bounded_cursor, bounded_more) =
        select_older(&items, items.len(), seq, policy, &default_row_cost);
    let requests = if matches!(options.work, Some((WorkMode::Work, _))) {
        Vec::new()
    } else {
        missing_interrupt_requests(&indexed, &bounded)
    };
    let mut page: Vec<Value> = requests.into_iter().chain(bounded).collect();
    renumber(&mut page);
    if options.conversation_only {
        page.retain(|row| is_conversation_item(item(row)));
    }
    let wanted: HashSet<&str> = page
        .iter()
        .filter(|row| item(row)["type"] == "subagent" && row["sourceThreadId"] == thread_id)
        .filter_map(|row| item(row)["subagentId"].as_str())
        .collect();
    let mut out = json!({
        "snapshotSequence": seq,
        "items": page,
        "nextCursor": if bounded_more { bounded_cursor } else { page_cursor },
        "hasMoreHistory": bounded_more || page_more,
    });
    let records: Vec<&Value> = subagents
        .iter()
        .filter(|s| s["id"].as_str().is_some_and(|id| wanted.contains(id)))
        .collect();
    if !records.is_empty() {
        out["subagents"] = json!(records);
    }
    Some(out)
}

fn is_local(thread_id: &str, row: &Value) -> bool {
    row["visibility"] == "local" || row["sourceThreadId"] == thread_id
}

fn pending_request_ids(projection: &Value) -> HashSet<String> {
    projection["runtimeRequests"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|request| request["status"] == "pending")
        .filter_map(|request| request["id"].as_str().map(str::to_owned))
        .collect()
}

/// Clients build the answer panel of an open question or approval from its row, and a run that
/// kept working pushes that row out of the newest turns.
fn is_retained_dependency(item: &Value, pending: &HashSet<String>) -> bool {
    item["type"] == "run_interrupt_request"
        || (matches!(
            item["type"].as_str(),
            Some("user_input_request" | "approval_request")
        ) && item["requestId"]
            .as_str()
            .is_some_and(|id| pending.contains(id)))
}

fn array<'a>(value: &'a Value, key: &str) -> &'a [Value] {
    value[key].as_array().map_or(&[], Vec::as_slice)
}

/// `messagesForBoundedProjection`: the window's messages, the latest and active runs' messages,
/// and the ones clients keep outside the window.
fn bounded_messages(projection: &Value, turn_items: &[Value]) -> Vec<Value> {
    let mut messages: HashSet<String> = turn_items
        .iter()
        .filter_map(|item| item["messageId"].as_str().map(str::to_owned))
        .collect();
    let runs = array(projection, "runs");
    let latest = runs
        .iter()
        .max_by_key(|run| run["ordinal"].as_u64().unwrap_or(0))
        .and_then(|run| run["id"].as_str());
    let mut retained_runs: HashSet<String> = HashSet::new();
    for run in runs {
        let active = matches!(
            run["status"].as_str(),
            Some("preparing" | "starting" | "running" | "waiting" | "queued")
        );
        if active || run["id"].as_str() == latest {
            if let Some(id) = run["id"].as_str() {
                retained_runs.insert(id.to_owned());
            }
            if let Some(message) = run["userMessageId"].as_str() {
                messages.insert(message.to_owned());
            }
        }
    }
    array(projection, "messages")
        .iter()
        .filter(|message| {
            message["id"]
                .as_str()
                .is_some_and(|id| messages.contains(id))
                || message["runId"]
                    .as_str()
                    .is_some_and(|run| retained_runs.contains(run))
                || message
                    .get("delegatedCompletion")
                    .is_some_and(|v| !v.is_null())
                || message["workflowScript"] == true
        })
        .cloned()
        .collect()
}

/// `buildBoundedThreadProjection` with `PAGE_POLICY`: the projection with only its newest window
/// of the timeline, and the cursor to the turns before it.
pub(crate) fn bounded_projection(projection: &Value, seq: u64) -> (Value, Option<String>, bool) {
    let (projection, cursor, more, _) = bounded_with_prompt(projection, seq, None);
    (projection, cursor, more)
}

pub(crate) const PROMPT_LIMIT: usize = PAGE_POLICY.max_encoded_bytes / 4;

// The last input that actually starts a turn must be a user prompt. A wake
// notification in a different run breaks the connection to an older prompt.
pub(crate) fn last_prompt<'a>(items: &[&'a Value]) -> Option<&'a Value> {
    let starts = turn_starts(items);
    starts
        .iter()
        .rposition(|start| *start)
        .map(|i| items[i])
        .filter(|i| is_user_turn(i))
}

pub(crate) fn snapshot_with_gap(
    projection: &Value,
    windowed: bool,
    seq: u64,
    items: &[Value],
    defer: bool,
) -> (Value, Option<String>, bool, Option<String>) {
    let read = if windowed {
        window_read(projection)
    } else {
        let work = defer.then(|| crate::deferred_work::WorkContext::of(projection, items));
        snapshot_read(projection, &Kept::of(projection, items), work.as_ref())
    };
    let candidate = || {
        let rows = array(&read, "visibleTurnItems");
        let first = item(rows.first()?)["ordinal"].as_u64()?;
        if projection["thread"]["forkedFrom"]["type"] == "run"
            || rows
                .iter()
                .any(|row| row["visibility"] != "local" || is_user_turn(item(row)))
        {
            return None;
        }
        let (prompt, earlier) = if windowed {
            let saved = &projection[KEPT_FIELD]["prompt"];
            (saved.get("item")?, saved["earlier"] == true)
        } else {
            let timeline = array(projection, "visibleTurnItems");
            let inputs = timeline
                .iter()
                .map(item)
                .take_while(|i| i["ordinal"].as_u64().is_some_and(|o| o <= first))
                .filter(|i| matches!(i["type"].as_str(), Some("user_message" | "notification")))
                .collect::<Vec<_>>();
            let prompt = last_prompt(&inputs)?;
            (
                prompt,
                item(timeline.first()?)["ordinal"].as_u64()? < prompt["ordinal"].as_u64()?,
            )
        };
        if prompt["ordinal"].as_u64()? >= first || bytes_of(prompt) > PROMPT_LIMIT {
            return None;
        }
        Some((
            json!({"position":0,"visibility":"local","sourceThreadId":projection["thread"]["id"],"sourceItemId":prompt["id"],"item":prompt}),
            earlier,
        ))
    };
    bounded_with_prompt(&read, seq, candidate())
}

fn bounded_with_prompt(
    projection: &Value,
    seq: u64,
    prompt: Option<(Value, bool)>,
) -> (Value, Option<String>, bool, Option<String>) {
    let thread_id = projection["thread"]["id"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let run_ordinals: HashMap<&str, u64> = array(projection, "runs")
        .iter()
        .filter_map(|run| Some((run["id"].as_str()?, run["ordinal"].as_u64()?)))
        .collect();
    let mut latest_todo: Option<&str> = None;
    let mut latest_todo_ordinal: i64 = -1;
    for plan in array(projection, "plans") {
        let ordinal = plan["runId"].as_str().and_then(|run| run_ordinals.get(run));
        if let Some(&ordinal) = ordinal {
            if plan["kind"] == "todo_list"
                && plan["status"] != "superseded"
                && ordinal as i64 >= latest_todo_ordinal
            {
                latest_todo = plan["id"].as_str();
                latest_todo_ordinal = ordinal as i64;
            }
        }
    }
    let is_latest_todo = |plan: &Value| latest_todo.is_some() && plan["id"].as_str() == latest_todo;
    let mut control = projection.clone();
    // Upstream omits default-valued fields on disk. Restore them on the
    // outgoing projection without changing the stored provider records.
    for thread in control["providerThreads"]
        .as_array_mut()
        .into_iter()
        .flatten()
    {
        if let Some(fields) = thread.as_object_mut() {
            fields
                .entry("pendingBackgroundTasks")
                .or_insert_with(|| json!([]));
            for key in ["contextUsage", "nativeMetadata", "goal"] {
                fields.entry(key).or_insert(Value::Null);
            }
        }
    }
    // The database window orders nodes by COALESCE(started_at, ''), node_id.
    // In-memory snapshots also need that tie-breaker for compact run IDs.
    if let Some(nodes) = control["nodes"].as_array_mut() {
        nodes.sort_by(|a, b| {
            fn key(node: &Value) -> &str {
                node["startedAt"].as_str().unwrap_or_default()
            }
            key(a)
                .cmp(key(b))
                .then_with(|| a["id"].as_str().cmp(&b["id"].as_str()))
        });
    }
    control["plans"] = json!(array(projection, "plans")
        .iter()
        .filter(|plan| plan["status"] == "active" || is_latest_todo(plan))
        .collect::<Vec<_>>());
    control["contextHandoffs"] = json!(array(projection, "contextHandoffs")
        .iter()
        .filter(|h| matches!(h["status"].as_str(), Some("pending" | "ready")))
        .collect::<Vec<_>>());
    let pending = pending_request_ids(&control);
    let reserve: usize = array(&control, "turnItems")
        .iter()
        .filter(|item| is_retained_dependency(item, &pending))
        .map(bytes_of)
        .sum();
    let mut bare = control.clone();
    for key in ["messages", "turnItems", "visibleTurnItems"] {
        bare[key] = json!([]);
    }
    let control_bytes = bytes_of(&bare);
    // Control state cannot be paged, so the window keeps half the budget; dependency cards take
    // their reserve from that half.
    let half = (PAGE_POLICY.max_encoded_bytes / 2).saturating_sub(reserve);
    let rest = PAGE_POLICY
        .max_encoded_bytes
        .saturating_sub(reserve)
        .saturating_sub(control_bytes)
        .saturating_sub(1_024);
    let window_policy = Policy {
        max_encoded_bytes: half.max(rest),
        ..PAGE_POLICY
    };
    // Local rows are charged twice: a bounded snapshot also carries them in `turnItems`.
    let cost = |row: &Value| {
        let bytes = bytes_of(row);
        if is_local(&thread_id, row) {
            bytes + bytes_of(item(row))
        } else {
            bytes
        }
    };
    let rows = array(&control, "visibleTurnItems").to_vec();
    let budget = window_policy.max_encoded_bytes;
    let prompt_bytes = prompt.as_ref().map_or(0, |(row, _)| cost(row));
    let mut gap = None;
    let select = |bytes| {
        select_older(
            &rows,
            rows.len(),
            seq,
            Policy {
                max_encoded_bytes: bytes,
                ..window_policy
            },
            &cost,
        )
    };
    let (mut visible, mut cursor, mut has_more) = select(budget.saturating_sub(prompt_bytes));
    if let Some((row, earlier)) = prompt {
        if visible.iter().map(cost).sum::<usize>() + prompt_bytes > budget {
            (visible, cursor, has_more) = select(budget);
        } else if let Some(first) = visible.first().filter(|_| {
            visible
                .iter()
                .find_map(|r| item(r)["runId"].as_str())
                .is_some_and(|id| item(&row)["runId"] == id)
        }) {
            let at = |r: &Value| {
                encode_cursor(
                    seq,
                    &thread_id,
                    r["sourceItemId"].as_str().unwrap_or_default(),
                    0,
                    item(r)["ordinal"].as_u64(),
                )
            };
            gap = cursor.take().or_else(|| Some(at(first)));
            cursor = earlier.then(|| at(&row));
            has_more = earlier;
            visible.insert(0, row);
        }
    }
    renumber(&mut visible);
    let mut turn_items: Vec<Value> = visible
        .iter()
        .filter(|row| is_local(&thread_id, row))
        .map(|row| item(row).clone())
        .collect();
    let in_window: HashSet<String> = visible
        .iter()
        .filter(|row| is_local(&thread_id, row))
        .filter_map(|row| row["sourceItemId"].as_str().map(str::to_owned))
        .collect();
    for item in array(&control, "turnItems") {
        let id = item["id"].as_str().unwrap_or_default();
        if is_retained_dependency(item, &pending) && !in_window.contains(id) {
            turn_items.push(item.clone());
        }
    }
    let plan_ids: HashSet<&str> = turn_items
        .iter()
        .filter(|i| matches!(i["type"].as_str(), Some("proposed_plan" | "todo_list")))
        .filter_map(|i| i["planId"].as_str())
        .collect();
    let handoff_ids: HashSet<&str> = turn_items
        .iter()
        .filter(|i| i["type"] == "handoff")
        .filter_map(|i| i["contextHandoffId"].as_str())
        .collect();
    let plans: Vec<Value> = array(projection, "plans")
        .iter()
        .filter(|plan| {
            plan["status"] == "active"
                || is_latest_todo(plan)
                || plan["id"].as_str().is_some_and(|id| plan_ids.contains(id))
        })
        .map(|plan| {
            if plan["status"] == "active" || is_latest_todo(plan) {
                return plan.clone();
            }
            let mut plan = plan.clone();
            let fields = plan.as_object_mut().expect("plan");
            if fields.get("kind").and_then(Value::as_str) == Some("proposed_plan") {
                fields.insert("markdown".into(), json!(""));
            } else {
                fields.shift_remove("explanation");
            }
            fields.insert("detailInTurnItem".into(), json!(true));
            plan
        })
        .collect();
    let handoffs: Vec<Value> = array(projection, "contextHandoffs")
        .iter()
        .filter(|h| {
            matches!(h["status"].as_str(), Some("pending" | "ready"))
                || h["id"].as_str().is_some_and(|id| handoff_ids.contains(id))
        })
        .map(|h| {
            if matches!(h["status"].as_str(), Some("pending" | "ready")) {
                return h.clone();
            }
            let mut h = h.clone();
            let fields: &mut Map<String, Value> = h.as_object_mut().expect("handoff");
            fields.insert("summaryText".into(), json!(""));
            fields.insert("detailInTurnItem".into(), json!(true));
            h
        })
        .collect();
    let messages = bounded_messages(&control, &turn_items);
    let mut bounded = control;
    bounded["plans"] = json!(plans);
    bounded["contextHandoffs"] = json!(handoffs);
    bounded["messages"] = json!(messages);
    bounded["turnItems"] = json!(turn_items);
    bounded["visibleTurnItems"] = json!(visible);
    (bounded, cursor, has_more, gap)
}

/// `THREAD_HISTORY_SNAPSHOT_ROW_LIMIT`, the snapshot read's row limit.
const SNAPSHOT_ROW_LIMIT: usize = 75 + 2;
/// `THREAD_HISTORY_TURN_SNAPSHOT_ROW_LIMIT`: the row limit once the newest user turn fits whole.
const TURN_SNAPSHOT_ROW_LIMIT: usize = 500 + 2;

fn active(value: &Value, statuses: &[&str]) -> bool {
    value["status"]
        .as_str()
        .is_some_and(|s| statuses.contains(&s))
}

/// `getThreadSnapshotWindow`'s `long_turn` with deferred work: more than `max_turn_items` of the
/// newest rows sure to keep their own row (`visible_tail`: the newest `TURN_SNAPSHOT_ROW_LIMIT`
/// timeline rows from the boundary on that are not work, and the live run's rows) are in the
/// newest user turn, so the window pages from inside that turn with the snapshot's row limit.
fn long_turn(
    rows: &[Value],
    boundary: Option<usize>,
    latest: usize,
    work: &crate::deferred_work::WorkContext<'_>,
    projection: &Value,
) -> bool {
    let ordinal = |row: &Value| item(row)["ordinal"].as_i64().unwrap_or_default();
    let from = boundary.map_or(i64::MIN, |index| ordinal(&rows[index]));
    let mut tail: Vec<i64> = rows
        .iter()
        .filter(|row| ordinal(row) >= from)
        .filter(|row| {
            !item(row)["type"]
                .as_str()
                .is_some_and(|kind| crate::deferred_work::DEFERRED_WORK_TYPES.contains(&kind))
        })
        .map(ordinal)
        .rev()
        .take(TURN_SNAPSHOT_ROW_LIMIT)
        .collect();
    let mut live: Vec<i64> = work
        .live_run_ordinals(array(projection, "attempts"))
        .into_iter()
        .filter(|at| *at >= from)
        .collect();
    live.sort_unstable_by(|a, b| b.cmp(a));
    tail.extend(live.into_iter().take(TURN_SNAPSHOT_ROW_LIMIT));
    tail.sort_unstable_by(|a, b| b.cmp(a));
    tail.dedup();
    tail.truncate(TURN_SNAPSHOT_ROW_LIMIT);
    let latest = ordinal(&rows[latest]);
    tail.iter().filter(|at| **at >= latest).count() > PAGE_POLICY.max_turn_items
}

/// The projection a bounded snapshot reads (`getThreadSnapshotWindow` with `userTurnLimit`):
///
/// - rows from the `max_user_turns + 2`th newest user turn on (or the `MAX_RAW_TURNS + 2`th
///   newest turn start when there are fewer user turns), and of those the newest 502 when the
///   newest user turn has 1 to 500 rows, else the newest 77;
/// - the interrupt requests of the results among them, and the thread's newest item;
/// - those rows renumbered from 0 as its timeline, so the window's cursor counts from there, and
///   as its turn items with the pending request cards;
/// - the runs, attempts, nodes, subagents and provider sessions of those rows, and the live ones.
fn snapshot_read(
    projection: &Value,
    kept: &Kept,
    defer: Option<&crate::deferred_work::WorkContext<'_>>,
) -> Value {
    snapshot_read_with(projection, PAGE_POLICY.max_user_turns, kept, defer)
}

/// [`snapshot_read`] with `user_turn_limit` user turns (`userTurnLimit`), or, without one, only
/// the newest 77 rows: no user turn bounds the window or widens it to a whole turn, as
/// `getThreadSnapshotWindow` reads for `orchestration.getThreadProjection`.
fn snapshot_read_with(
    projection: &Value,
    user_turn_limit: Option<usize>,
    kept_too: &Kept,
    defer: Option<&crate::deferred_work::WorkContext<'_>>,
) -> Value {
    let timeline = array(projection, "visibleTurnItems");
    let mut rows = timeline;
    let limit = user_turn_limit.unwrap_or(0) + 2;
    let items: Vec<&Value> = rows.iter().map(item).collect();
    let starts = turn_starts(&items);
    let user_turns: Vec<usize> = (0..rows.len())
        .filter(|&i| starts[i] && item(&rows[i])["createdBy"] == "user")
        .collect();
    let anchors: Vec<usize> = (0..rows.len()).filter(|&i| starts[i]).collect();
    let found = if user_turn_limit.is_none() {
        None
    } else if user_turns.len() >= limit {
        Some(user_turns[user_turns.len() - limit])
    } else if anchors.len() >= PAGE_POLICY.max_raw_turns + 2 {
        Some(anchors[anchors.len() - (PAGE_POLICY.max_raw_turns + 2)])
    } else {
        None
    };
    let boundary = found.unwrap_or(0);
    let latest = user_turns
        .last()
        .copied()
        .filter(|_| user_turn_limit.is_some());
    let newest_turn_rows = latest.map(|latest| rows.len() - latest.max(boundary));
    let mut row_limit = match newest_turn_rows {
        Some(n) if (1..=PAGE_POLICY.max_turn_items).contains(&n) => TURN_SNAPSHOT_ROW_LIMIT,
        _ => SNAPSHOT_ROW_LIMIT,
    };
    let mut first = boundary.max(rows.len().saturating_sub(row_limit));
    // Deferred work (`deferWork`, once the thread has a user turn): finished work folds first, and
    // the window is the newest rows of what is left.
    let folded;
    let items: Vec<&Value> = match (defer, latest) {
        (Some(work), Some(latest)) => {
            folded = work.fold(timeline, &work.blocked_stored());
            let long_turn = long_turn(timeline, found, latest, work, projection);
            row_limit = if long_turn {
                SNAPSHOT_ROW_LIMIT
            } else {
                let from = latest.max(boundary) as u64;
                let n = folded
                    .iter()
                    .filter(|row| position(row) >= from)
                    .take(PAGE_POLICY.max_turn_items + 1)
                    .count();
                if (1..=PAGE_POLICY.max_turn_items).contains(&n) {
                    TURN_SNAPSHOT_ROW_LIMIT
                } else {
                    SNAPSHOT_ROW_LIMIT
                }
            };
            let start = folded
                .iter()
                .position(|row| position(row) >= boundary as u64)
                .unwrap_or(folded.len());
            first = start.max(folded.len().saturating_sub(row_limit));
            rows = &folded;
            rows.iter().map(item).collect()
        }
        _ => items,
    };
    let mut kept: Vec<usize> = (first..rows.len()).collect();
    let results: HashSet<&str> = kept
        .iter()
        .filter(|&&i| items[i]["type"] == "run_interrupt_result")
        .filter_map(|&i| items[i]["runId"].as_str())
        .collect();
    kept.extend((0..first).filter(|&i| {
        items[i]["type"] == "run_interrupt_request"
            && items[i]["runId"]
                .as_str()
                .is_some_and(|run| results.contains(run))
    }));
    if !rows.is_empty() {
        kept.push(rows.len() - 1);
    }
    kept.sort_unstable();
    kept.dedup();
    // Pending requests outlive their turn's window; clients read their prompt from the card.
    let pending = pending_request_ids(projection);
    let in_read: HashSet<&str> = kept
        .iter()
        .filter_map(|&i| items[i]["id"].as_str())
        .collect();
    let cards: Vec<Value> = array(projection, "turnItems")
        .iter()
        .filter(|i| {
            matches!(
                i["type"].as_str(),
                Some("approval_request" | "user_input_request")
            )
        })
        .filter(|i| {
            i["requestId"]
                .as_str()
                .is_some_and(|id| pending.contains(id))
        })
        .filter(|i| i["id"].as_str().is_some_and(|id| !in_read.contains(id)))
        .cloned()
        .collect();
    read_of(
        projection,
        kept.iter().map(|&i| rows[i].clone()).collect(),
        cards,
        kept_too,
    )
}

/// The thread's latest todo list (`getThreadSnapshotWindow`'s `latestTodoList`): a window keeps
/// it, its run and that run's provider thread, so a newer completion keeps an older active list
/// from resurfacing.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct LatestTodo {
    pub plan_id: String,
    pub run_id: String,
    pub provider_thread_id: Option<String>,
    /// The greatest plan id of its run, which orders it among that run's plans.
    pub last_plan_id: Option<String>,
}

/// What a window keeps besides its rows' cohort: the run the thread's shell row presents
/// (`presentedShellRunId`) and the latest todo list.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Kept {
    pub presented_run: Option<String>,
    pub latest_todo: Option<LatestTodo>,
    /// The thread's newest turn item, shown or not: a window always reads it, so what it names
    /// is in the window's cohort.
    pub newest_item: Option<Value>,
}

const LIVE_RUN: [&str; 5] = ["queued", "preparing", "starting", "running", "waiting"];

impl Kept {
    /// From a whole projection (wire shape) and every one of its turn items as stored (`items`,
    /// shown or not), as the database's queries read them.
    pub(crate) fn of(projection: &Value, items: &[Value]) -> Kept {
        Kept {
            presented_run: presented_run(projection, items),
            latest_todo: latest_todo(projection, items),
            newest_item: items
                .iter()
                .max_by(|a, b| {
                    (a["ordinal"].as_i64(), a["id"].as_str())
                        .cmp(&(b["ordinal"].as_i64(), b["id"].as_str()))
                })
                .cloned(),
        }
    }

    /// As a window read from the database carries it (`statev2::read::thread_window`).
    pub(crate) fn to_value(&self) -> Value {
        json!({
            "presentedRun": self.presented_run,
            "latestTodo": self.latest_todo.as_ref().map(|todo| json!({
                "planId": todo.plan_id, "runId": todo.run_id,
                "providerThreadId": todo.provider_thread_id, "lastPlanId": todo.last_plan_id,
            })),
            "newestItem": self.newest_item,
        })
    }

    fn from_value(value: &Value) -> Kept {
        let text = |value: &Value| value.as_str().map(str::to_owned);
        Kept {
            presented_run: text(&value["presentedRun"]),
            latest_todo: value["latestTodo"].as_object().map(|todo| LatestTodo {
                plan_id: text(&todo["planId"]).unwrap_or_default(),
                run_id: text(&todo["runId"]).unwrap_or_default(),
                provider_thread_id: text(&todo["providerThreadId"]),
                last_plan_id: text(&todo["lastPlanId"]),
            }),
            newest_item: Some(value["newestItem"].clone()).filter(|item| !item.is_null()),
        }
    }
}

/// Where a window read from the database carries [`Kept`] in its projection until it is read.
pub(crate) const KEPT_FIELD: &str = "_windowKept";

/// `presentedShellRunId`: the newest run that is not held in the queue, not silent (an idle
/// compaction), and not cancelled before it started while an earlier run outlived it.
fn presented_run(projection: &Value, items: &[Value]) -> Option<String> {
    let runs = array(projection, "runs");
    let ordinal = |run: &Value| run["ordinal"].as_i64().unwrap_or_default();
    // `isSilentShellRun`: an idle compaction's run that did not fail, over every stored item.
    let silent = |run: &Value| {
        run["status"] != "failed"
            && array(projection, "messages").iter().any(|message| {
                message["id"] == run["userMessageId"]
                    && crate::projection_shell::idle_compaction(message)
            })
            && !items.iter().any(|item| {
                item["runId"] == run["id"]
                    && item["type"] == "compaction"
                    && item["status"] == "failed"
            })
    };
    let completed = |run: &Value| crate::projection_shell::millis(&run["completedAt"]);
    let outlived = |run: &Value| {
        run["status"] == "cancelled"
            && run["startedAt"].is_null()
            && completed(run).is_some_and(|at| {
                runs.iter().any(|earlier| {
                    ordinal(earlier) < ordinal(run)
                        && earlier["status"] != "queued"
                        && !silent(earlier)
                        && completed(earlier).is_none_or(|done| done >= at)
                })
            })
    };
    runs.iter()
        .filter(|run| !(run["status"] == "queued" && run["queueHeld"] == true))
        .filter(|run| !outlived(run) && !silent(run))
        .max_by(|a, b| (ordinal(a), a["id"].as_str()).cmp(&(ordinal(b), b["id"].as_str())))
        .and_then(|run| run["id"].as_str().map(str::to_owned))
}

/// `latestTodoList`: the newest run's todo list (not superseded), and when that run has several,
/// the one its newest todo row names.
fn latest_todo(projection: &Value, items: &[Value]) -> Option<LatestTodo> {
    let runs: HashMap<&str, &Value> = array(projection, "runs")
        .iter()
        .filter_map(|run| Some((run["id"].as_str()?, run)))
        .collect();
    let plans = array(projection, "plans");
    let todo = |plan: &Value| plan["kind"] == "todo_list" && plan["status"] != "superseded";
    let (owner_plan, owner) = plans
        .iter()
        .filter(|plan| todo(plan))
        .filter_map(|plan| Some((plan, *runs.get(plan["runId"].as_str()?)?)))
        .max_by(|(a, ra), (b, rb)| {
            (ra["ordinal"].as_i64(), a["id"].as_str())
                .cmp(&(rb["ordinal"].as_i64(), b["id"].as_str()))
        })?;
    let run_id = owner["id"].as_str()?.to_owned();
    let in_run = |plan: &&Value| plan["runId"].as_str() == Some(run_id.as_str());
    let run_todos: HashSet<&str> = plans
        .iter()
        .filter(in_run)
        .filter(|plan| todo(plan))
        .filter_map(|plan| plan["id"].as_str())
        .collect();
    let owner_id = owner_plan["id"].as_str()?;
    let plan_id = if run_todos.iter().any(|id| *id != owner_id) {
        items
            .iter()
            .filter(|item| {
                item["type"] == "todo_list" && item["runId"].as_str() == Some(run_id.as_str())
            })
            .filter(|item| {
                item["planId"]
                    .as_str()
                    .is_some_and(|id| run_todos.contains(id))
            })
            .max_by_key(|item| item["ordinal"].as_i64())
            .and_then(|item| item["planId"].as_str())
            .unwrap_or(owner_id)
    } else {
        owner_id
    };
    Some(LatestTodo {
        plan_id: plan_id.to_owned(),
        run_id: run_id.clone(),
        provider_thread_id: owner["providerThreadId"].as_str().map(str::to_owned),
        last_plan_id: plans
            .iter()
            .filter(in_run)
            .filter_map(|plan| plan["id"].as_str())
            .max()
            .map(str::to_owned),
    })
}

/// The read of a window: `projection` with `rows`, the window's timeline rows in order, as its
/// timeline renumbered from 0, those rows' items and `cards` (pending request cards outside them)
/// as its turn items, and of every other collection what the rows name (their cohort), what is
/// live, and what [`Kept`] keeps, as `getThreadSnapshotWindow` reads them. `projection` needs only
/// the nodes those name and their ancestors, and the live ones.
fn read_of(projection: &Value, mut rows: Vec<Value>, cards: Vec<Value>, kept: &Kept) -> Value {
    renumber(&mut rows);
    let newest = kept.newest_item.as_ref().map(crate::wire_items::wire_item);
    let mut items: Vec<&Value> = rows.iter().map(item).collect();
    let mut turn_items: Vec<Value> = items.iter().map(|&i| i.clone()).collect();
    if let Some(newest) = &newest {
        // A window reads the newest item even when the timeline does not show it.
        if !items.iter().any(|i| i["id"] == newest["id"]) {
            items.push(newest);
            if !cards.iter().any(|card| card["id"] == newest["id"]) {
                turn_items.push(newest.clone());
            }
        }
    }
    turn_items.extend(cards);
    turn_items.sort_by(|a, b| {
        (a["ordinal"].as_u64(), a["id"].as_str()).cmp(&(b["ordinal"].as_u64(), b["id"].as_str()))
    });

    // The cohort: what the read rows name.
    let cohort = |field: &str| -> HashSet<String> {
        items
            .iter()
            .filter_map(|i| i[field].as_str().map(str::to_owned))
            .collect()
    };
    let cohort_runs = cohort("runId");
    let cohort_provider_threads = cohort("providerThreadId");
    let cohort_provider_turns = cohort("providerTurnId");
    let cohort_messages = cohort("messageId");
    let cohort_plans = cohort("planId");
    let cohort_checkpoints = cohort("checkpointId");
    let cohort_handoffs = cohort("contextHandoffId");
    let named =
        |set: &HashSet<String>, value: &Value| value.as_str().is_some_and(|id| set.contains(id));
    let latest_todo = kept.latest_todo.as_ref();
    let runs = array(projection, "runs");
    let live_run_ids: HashSet<&str> = runs
        .iter()
        .filter(|run| active(run, &LIVE_RUN))
        .filter_map(|run| run["id"].as_str())
        .collect();
    // A todo list of a run that is no longer live.
    let settled_todo = |record: &Value| {
        record["kind"] == "todo_list"
            && record["runId"]
                .as_str()
                .is_some_and(|run| !live_run_ids.contains(run))
    };
    let provider_run = latest_todo.and_then(|_| {
        runs.iter()
            .filter(|run| !run["providerThreadId"].is_null() && !run["startedAt"].is_null())
            .max_by_key(|run| run["ordinal"].as_i64())
            .and_then(|run| run["id"].as_str())
    });
    let kept_runs: Vec<Value> = runs
        .iter()
        .filter(|run| {
            active(run, &LIVE_RUN)
                || run["id"].as_str().is_some_and(|id| {
                    cohort_runs.contains(id)
                        || kept.presented_run.as_deref() == Some(id)
                        || latest_todo.is_some_and(|todo| todo.run_id == id)
                        || provider_run == Some(id)
                })
        })
        .cloned()
        .collect();
    let live = ["pending", "starting", "running", "waiting"];
    let attempts: Vec<Value> = array(projection, "attempts")
        .iter()
        .filter(|a| active(a, &live) || named(&cohort_runs, &a["runId"]))
        .cloned()
        .collect();
    let mut node_ids: HashSet<String> = HashSet::new();
    let mut add = |id: Option<&str>| {
        if let Some(id) = id {
            node_ids.insert(id.to_owned());
        }
    };
    for i in &items {
        add(i["nodeId"].as_str());
    }
    for node in array(projection, "nodes") {
        if active(node, &live) && !settled_todo(node) {
            add(node["id"].as_str());
        }
    }
    for attempt in &attempts {
        add(attempt["rootNodeId"].as_str());
    }
    for run in runs {
        if active(run, &LIVE_RUN) || named(&cohort_runs, &run["id"]) {
            add(run["rootNodeId"].as_str());
        }
    }
    for request in array(projection, "runtimeRequests") {
        if active(request, &["pending", "waiting"]) {
            add(request["nodeId"].as_str());
        }
    }
    for subagent in array(projection, "subagents") {
        if active(subagent, &live) {
            add(subagent["parentNodeId"].as_str());
        }
    }
    for turn in array(projection, "providerTurns") {
        if active(turn, &["starting", "running", "waiting"]) {
            add(turn["nodeId"].as_str());
        }
    }
    // Every retained node's ancestors.
    let parents: HashMap<&str, &str> = array(projection, "nodes")
        .iter()
        .filter_map(|n| Some((n["id"].as_str()?, n["parentNodeId"].as_str()?)))
        .collect();
    let mut frontier: Vec<String> = node_ids.iter().cloned().collect();
    while let Some(id) = frontier.pop() {
        if let Some(parent) = parents.get(id.as_str()) {
            if node_ids.insert((*parent).to_owned()) {
                frontier.push((*parent).to_owned());
            }
        }
    }
    let keep = |key: &str, keep: &dyn Fn(&Value) -> bool| -> Value {
        Value::Array(
            array(projection, key)
                .iter()
                .filter(|r| keep(r))
                .cloned()
                .collect(),
        )
    };
    let nodes = keep("nodes", &|n| named(&node_ids, &n["id"]));
    let subagents = keep("subagents", &|s| {
        active(s, &live) || named(&cohort_runs, &s["runId"]) || named(&node_ids, &s["parentNodeId"])
    });
    let provider_threads = keep("providerThreads", &|t| {
        t["status"] == "active"
            || named(&cohort_provider_threads, &t["id"])
            || named(&node_ids, &t["ownerNodeId"])
            || latest_todo.is_some_and(|todo| {
                todo.provider_thread_id.is_some()
                    && t["id"].as_str() == todo.provider_thread_id.as_deref()
            })
    });
    let cohort_sessions: HashSet<String> = array(projection, "providerThreads")
        .iter()
        .filter(|t| named(&cohort_provider_threads, &t["id"]))
        .filter_map(|t| t["providerSessionId"].as_str().map(str::to_owned))
        .collect();
    let provider_sessions = keep("providerSessions", &|s| {
        active(s, &["starting", "running", "waiting"]) || named(&cohort_sessions, &s["id"])
    });
    let provider_turns = keep("providerTurns", &|t| {
        active(t, &["starting", "running", "waiting"])
            || named(&cohort_provider_turns, &t["id"])
            || named(&node_ids, &t["nodeId"])
    });
    let runtime_requests = keep("runtimeRequests", &|r| {
        active(r, &["pending", "waiting"])
            || named(&node_ids, &r["nodeId"])
            || named(&cohort_provider_turns, &r["providerTurnId"])
    });
    let messages = keep("messages", &|m| {
        named(&cohort_messages, &m["id"])
            || m["runId"]
                .as_str()
                .is_some_and(|run| live_run_ids.contains(run))
    });
    let latest_plan = latest_todo.map(|todo| todo.plan_id.as_str());
    let mut plans: Vec<Value> = array(projection, "plans")
        .iter()
        .filter(|plan| {
            (plan["status"] == "active" && !settled_todo(plan))
                || plan["id"].as_str() == latest_plan
                || named(&cohort_plans, &plan["id"])
        })
        .cloned()
        .collect();
    // The selected list last within its run (`ORDER BY` the run's last plan id for it).
    plans.sort_by(|a, b| {
        let key = |plan: &Value| {
            let id = plan["id"].as_str().unwrap_or_default().to_owned();
            if Some(id.as_str()) == latest_plan {
                let last = latest_todo
                    .and_then(|t| t.last_plan_id.clone())
                    .unwrap_or_default();
                (last, true)
            } else {
                (id, false)
            }
        };
        key(a).cmp(&key(b))
    });
    let checkpoint_scopes = keep("checkpointScopes", &|s| {
        named(&cohort_runs, &s["runId"]) || named(&node_ids, &s["nodeId"]) || s["kind"] == "manual"
    });
    // The diff of the last finished turn stays in reach while a long run is at work.
    let last_ready = array(projection, "checkpoints")
        .iter()
        .filter(|c| c["status"] == "ready" && c["appRunOrdinal"].is_i64())
        .max_by_key(|c| c["appRunOrdinal"].as_i64())
        .and_then(|c| c["id"].as_str());
    let checkpoints = keep("checkpoints", &|c| {
        active(c, &["pending", "capturing"])
            || (c["runId"].is_null() && c["ordinalWithinScope"] == 0 && c["status"] == "ready")
            || (last_ready.is_some() && c["id"].as_str() == last_ready)
            || named(&cohort_checkpoints, &c["id"])
            || named(&cohort_runs, &c["runId"])
            || named(&node_ids, &c["nodeId"])
    });
    let context_handoffs = keep("contextHandoffs", &|h| {
        active(h, &["pending", "ready"]) || named(&cohort_handoffs, &h["id"])
    });
    let context_transfers = keep("contextTransfers", &|t| {
        active(t, &["pending", "running", "waiting"])
            || named(&cohort_runs, &t["targetRunId"])
            || named(&cohort_handoffs, &t["contextHandoffId"])
    });
    // The projection with these collections replaced, in its own field order. Only the other
    // fields are copied: a long thread's turn items and nodes are most of it.
    let mut replaced: Vec<(&str, Value)> = vec![
        ("runs", json!(kept_runs)),
        ("attempts", json!(attempts)),
        ("nodes", nodes),
        ("subagents", subagents),
        ("providerSessions", provider_sessions),
        ("providerThreads", provider_threads),
        ("providerTurns", provider_turns),
        ("runtimeRequests", runtime_requests),
        ("messages", messages),
        ("plans", json!(plans)),
        ("turnItems", json!(turn_items)),
        ("checkpointScopes", checkpoint_scopes),
        ("checkpoints", checkpoints),
        ("contextHandoffs", context_handoffs),
        ("contextTransfers", context_transfers),
        ("visibleTurnItems", json!(rows)),
    ];
    let mut read = Map::new();
    for (key, value) in projection.as_object().into_iter().flatten() {
        if key == KEPT_FIELD {
            continue;
        }
        let value = match replaced.iter().position(|(k, _)| k == key) {
            Some(index) => replaced.swap_remove(index).1,
            None => value.clone(),
        };
        read.insert(key.clone(), value);
    }
    for (key, value) in replaced {
        read.insert(key.to_owned(), value);
    }
    Value::Object(read)
}

/// The window a read of a thread answers from: a bounded snapshot's ([`bounded_snapshot`]) or
/// `orchestration.getThreadProjection`'s ([`bounded_read`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Window {
    Snapshot,
    /// A bounded snapshot with deferred work (`acceptDeferredWork`).
    Deferred,
    Read,
}

/// Where the database starts `window` (`getThreadSnapshotWindow`'s anchors), from `inputs`, the
/// thread's timeline rows' items that can start a turn (user messages and notifications) in order:
/// the item the window starts at (`None`: the timeline's first row) and the newest user turn's
/// item, whose rows decide the row limit ([`window_row_limit`]). Only these items start turns
/// ([`turn_starts`]), so they choose the same boundary as the whole timeline.
pub(crate) fn window_anchors(inputs: &[Value], window: Window) -> (Option<&Value>, Option<&Value>) {
    if window == Window::Read {
        return (None, None);
    }
    let limit = PAGE_POLICY.max_user_turns.unwrap_or(0) + 2;
    let items: Vec<&Value> = inputs.iter().collect();
    let starts = turn_starts(&items);
    let user_turns: Vec<usize> = (0..items.len())
        .filter(|&i| starts[i] && items[i]["createdBy"] == "user")
        .collect();
    let anchors: Vec<usize> = (0..items.len()).filter(|&i| starts[i]).collect();
    let boundary = if user_turns.len() >= limit {
        Some(user_turns[user_turns.len() - limit])
    } else if anchors.len() >= PAGE_POLICY.max_raw_turns + 2 {
        Some(anchors[anchors.len() - (PAGE_POLICY.max_raw_turns + 2)])
    } else {
        None
    };
    (
        boundary.map(|i| items[i]),
        user_turns.last().map(|&i| items[i]),
    )
}

/// How many rows a window keeps, given how many rows the newest user turn has from where the
/// window starts on (`None` without a user turn or a user-turn limit).
pub(crate) fn window_row_limit(newest_turn_rows: Option<usize>) -> usize {
    match newest_turn_rows {
        Some(n) if (1..=PAGE_POLICY.max_turn_items).contains(&n) => TURN_SNAPSHOT_ROW_LIMIT,
        _ => SNAPSHOT_ROW_LIMIT,
    }
}

/// More rows than this in the newest user turn need not be counted ([`window_row_limit`]).
pub(crate) const MAX_TURN_ROWS_COUNTED: usize = PAGE_POLICY.max_turn_items + 1;

/// The read of a window the database chose (`statev2::read::thread_window`): `projection` holds
/// only that window's rows as its timeline, and their items and the pending request cards outside
/// them as its turn items.
fn window_read(projection: &Value) -> Value {
    let rows = array(projection, "visibleTurnItems").to_vec();
    let in_rows: HashSet<&str> = rows
        .iter()
        .filter_map(|row| item(row)["id"].as_str())
        .collect();
    let cards = array(projection, "turnItems")
        .iter()
        .filter(|i| i["id"].as_str().is_some_and(|id| !in_rows.contains(id)))
        .cloned()
        .collect();
    read_of(
        projection,
        rows,
        cards,
        &Kept::from_value(&projection[KEPT_FIELD]),
    )
}

/// [`bounded_snapshot`] of a window the database chose ([`window_read`]).
pub(crate) fn bounded_snapshot_of_window(
    projection: &Value,
    seq: u64,
) -> (Value, Option<String>, bool) {
    bounded_projection(&window_read(projection), seq)
}

/// [`bounded_read`] of a window the database chose ([`window_read`]).
pub(crate) fn bounded_read_of_window(projection: &Value, seq: u64) -> Value {
    bounded_read_from(window_read(projection), seq)
}

/// A bounded snapshot's projection (`getThreadSnapshotWindow`, then
/// `buildBoundedThreadProjection`), with the cursor to the turns before it and whether there are any.
///
/// `items` are every one of the thread's turn items as stored, shown or not; with `defer`
/// (`acceptDeferredWork`), long stretches of finished work fold.
pub(crate) fn bounded_snapshot(
    projection: &Value,
    seq: u64,
    items: &[Value],
    defer: bool,
) -> (Value, Option<String>, bool) {
    let work = defer.then(|| crate::deferred_work::WorkContext::of(projection, items));
    bounded_projection(
        &snapshot_read(projection, &Kept::of(projection, items), work.as_ref()),
        seq,
    )
}

/// What `orchestration.getThreadProjection` answers: the newest window of rows with no user-turn
/// limit (`getThreadSnapshotWindow` with only `rowLimit`), bounded as a snapshot is
/// (`buildBoundedThreadProjection`), so a client that reads a long thread this way gets its
/// newest page, not the whole thread.
pub(crate) fn bounded_read(projection: &Value, seq: u64, items: &[Value]) -> Value {
    bounded_read_from(
        snapshot_read_with(projection, None, &Kept::of(projection, items), None),
        seq,
    )
}

fn bounded_read_from(mut read: Value, seq: u64) -> Value {
    // In the order the window's queries read them (no stream snapshot reorders these): attempts
    // by run id then ordinal, subagents by start then id. Nodes are ordered in bounded_with_prompt.
    let text = |value: &Value, key: &str| value[key].as_str().unwrap_or_default().to_owned();
    if let Some(attempts) = read["attempts"].as_array_mut() {
        attempts.sort_by_key(|a| {
            (
                text(a, "runId"),
                a["attemptOrdinal"].as_u64().unwrap_or(0),
                text(a, "id"),
            )
        });
    }
    if let Some(subagents) = read["subagents"].as_array_mut() {
        subagents.sort_by_key(|s| (text(s, "startedAt"), text(s, "id")));
    }
    bounded_projection(&read, seq).0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(index: usize, kind: &str, user: bool) -> Value {
        let id = format!("item:{index}");
        let mut item = json!({"id": id, "type": kind, "runId": format!("run:{}", index / 2)});
        if user {
            item["inputIntent"] = json!("turn_start");
            item["createdBy"] = json!("user");
        }
        json!({"position": index, "visibility": "local", "sourceThreadId": "thread:t",
            "sourceItemId": id, "item": item})
    }

    fn turns(count: usize) -> Vec<Value> {
        (0..count * 2)
            .map(|i| {
                if i % 2 == 0 {
                    row(i, "user_message", true)
                } else {
                    row(i, "error", false)
                }
            })
            .collect()
    }

    #[test]
    fn a_cursor_reads_back_as_the_reference_writes_it() {
        let cursor = encode_cursor(135, "thread:t", "turn-item:message:message%3A2", 4, None);
        // The reference's cursor for the same row, from a live run.
        assert_eq!(
            cursor,
            "eyJ2IjoxLCJzZXEiOjEzNSwic3QiOiJ0aHJlYWQ6dCIsInNpIjoidHVybi1pdGVtOm1lc3NhZ2U6bWVzc2FnZSUzQTIiLCJwIjo0fQ"
        );
        let decoded = decode_cursor(&cursor).unwrap();
        assert_eq!(
            (decoded.seq, decoded.p, decoded.o, decoded.inclusive),
            (135, 4, None, false)
        );
        let with_ordinal =
            encode_cursor(135, "thread:t", "turn-item:message:message%3A2", 4, Some(9));
        assert_eq!(decode_cursor(&with_ordinal).unwrap().o, Some(9));
        assert!(decode_cursor("not-a-cursor").is_none());
        assert!(decode_cursor("").is_none());
        assert!(decode_cursor(&"a".repeat(5000)).is_none());
    }

    #[test]
    fn a_snapshot_keeps_the_newest_ten_user_turns() {
        let rows = turns(12);
        let projection = json!({"thread": {"id": "thread:t"}, "runs": [], "plans": [],
            "contextHandoffs": [], "messages": [], "runtimeRequests": [],
            "turnItems": rows.iter().map(|r| r["item"].clone()).collect::<Vec<_>>(),
            "visibleTurnItems": rows});
        let (bounded, cursor, more) = bounded_projection(&projection, 7);
        assert!(more);
        let visible = bounded["visibleTurnItems"].as_array().unwrap();
        assert_eq!(visible.len(), 20);
        assert_eq!(visible[0]["sourceItemId"], "item:4");
        assert_eq!(visible[0]["position"], 0);
        assert_eq!(bounded["turnItems"].as_array().unwrap().len(), 20);
        let cursor = decode_cursor(&cursor.unwrap()).unwrap();
        assert_eq!((cursor.si.as_str(), cursor.p, cursor.seq), ("item:4", 4, 7));
    }

    #[test]
    fn a_stream_snapshot_counts_its_cursor_from_the_rows_it_read() {
        // 34 turns: the read starts at the 12th newest user turn (turn 22, row 44), so the
        // window's oldest row (turn 24, row 48) is at position 4 there, as the reference says.
        let rows = turns(34);
        let projection = json!({"thread": {"id": "thread:t"}, "visibleTurnItems": rows,
            "turnItems": [], "messages": [], "plans": [], "contextHandoffs": [], "runs": []});
        let (bounded, cursor, more) =
            bounded_snapshot(&projection, 3, array(&projection, "turnItems"), false);
        assert!(more);
        let cursor = decode_cursor(&cursor.unwrap()).unwrap();
        assert_eq!((cursor.si.as_str(), cursor.p), ("item:48", 4));
        assert_eq!(bounded["visibleTurnItems"][0]["sourceItemId"], "item:48");
    }

    #[test]
    fn a_prompt_before_a_long_turn_has_an_independent_gap_cursor() {
        let mut rows = vec![row(0, "user_message", true)];
        rows.extend((1..510).map(|i| row(i, "reasoning", false)));
        for (i, row) in rows.iter_mut().enumerate() {
            row["item"]["ordinal"] = json!(i + 1);
            row["item"]["runId"] = json!("run:0");
        }
        let mut projection = json!({"thread":{"id":"thread:t"},"visibleTurnItems":rows,
            "turnItems":[],"messages":[],"plans":[],"contextHandoffs":[],"runs":[]});
        let (bounded, cursor, more, gap) = snapshot_with_gap(&projection, false, 7, &[], false);
        assert!(!more && cursor.is_none());
        assert_eq!(bounded["visibleTurnItems"][0]["sourceItemId"], "item:0");
        assert_eq!(decode_cursor(&gap.unwrap()).unwrap().si, "item:435");
        projection["visibleTurnItems"][0]["item"]["text"] = json!("x".repeat(PROMPT_LIMIT));
        assert!(snapshot_with_gap(&projection, false, 7, &[], false)
            .3
            .is_none());
    }

    #[test]
    fn a_short_thread_fits_one_window() {
        let rows = turns(3);
        let projection = json!({"thread": {"id": "thread:t"}, "visibleTurnItems": rows,
            "turnItems": [], "messages": [], "plans": [], "contextHandoffs": [], "runs": []});
        let (_, cursor, more) = bounded_projection(&projection, 1);
        assert_eq!((cursor, more), (None, false));
    }

    #[test]
    fn a_page_reads_the_turns_before_its_cursor() {
        let rows = turns(50);
        // The snapshot's cursor: before the newest ten turns.
        let cursor = encode_cursor(9, "thread:t", "item:80", 80, None);
        let page =
            history_page(&rows, &[], "thread:t", &cursor, 9, PageOptions::default()).unwrap();
        let items = page["items"].as_array().unwrap();
        // Older pages allow forty user turns.
        assert_eq!(items.len(), 80);
        assert_eq!(items[0]["sourceItemId"], "item:0");
        assert_eq!(items[0]["position"], 0);
        assert_eq!(page["hasMoreHistory"], false);
        assert_eq!(page["nextCursor"], Value::Null);
        let cursor = encode_cursor(9, "thread:t", "item:90", 90, None);
        let page =
            history_page(&rows, &[], "thread:t", &cursor, 9, PageOptions::default()).unwrap();
        assert_eq!(page["items"][0]["sourceItemId"], "item:10");
        assert_eq!(page["hasMoreHistory"], true);
        let next = decode_cursor(page["nextCursor"].as_str().unwrap()).unwrap();
        assert_eq!((next.si.as_str(), next.p), ("item:10", 10));
        assert!(history_page(&rows, &[], "thread:t", "bad", 9, PageOptions::default()).is_none());
    }

    #[test]
    fn an_interrupt_result_brings_its_request() {
        let mut rows = turns(45);
        rows[5]["item"]["type"] = json!("run_interrupt_request");
        rows[5]["item"]["runId"] = json!("run:x");
        rows[85]["item"]["type"] = json!("run_interrupt_result");
        rows[85]["item"]["runId"] = json!("run:x");
        let cursor = encode_cursor(1, "thread:t", "item:88", 88, None);
        let page =
            history_page(&rows, &[], "thread:t", &cursor, 1, PageOptions::default()).unwrap();
        assert_eq!(page["items"][0]["sourceItemId"], "item:5");
    }
}

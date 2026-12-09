//! Codex rollout usage (`provider/Drivers/codexUsage.ts`).
//!
//! `token_count` events carry no model or service tier, so both carry forward:
//! the model from the latest `turn_context`, the tier from the latest
//! `thread_settings_applied`. Identified `token_usage_record` ledgers report
//! spending on their own; legacy snapshots are checked against cumulative counters.
use super::project::Select;
use super::record::{
    object, parse_timestamp_ms, string, Interner, Provider, Speed, Totals, UsageRecord,
};
use serde_json::{json, Map, Value};

pub(crate) const MARKERS: &[&[u8]] = &[
    b"\"token_count\"",
    b"\"token_usage_record\"",
    b"\"turn_context\"",
    b"\"thread_settings_applied\"",
    b"\"session_meta\"",
];

pub(crate) static SELECT: Select = Select::Fields(&[
    ("type", Select::All),
    ("timestamp", Select::All),
    (
        "payload",
        Select::Fields(&[
            ("type", Select::All),
            ("id", Select::All),
            ("session_id", Select::All),
            ("model_provider", Select::All),
            ("turn_id", Select::All),
            ("response_id", Select::All),
            ("model", Select::All),
            (
                "thread_settings",
                Select::Fields(&[("service_tier", Select::All)]),
            ),
            ("forked_from_id", Select::All),
            (
                "source",
                Select::Fields(&[(
                    "subagent",
                    Select::Fields(&[(
                        "thread_spawn",
                        Select::Fields(&[("parent_thread_id", Select::All)]),
                    )]),
                )]),
            ),
            (
                "info",
                Select::Fields(&[
                    ("last_token_usage", Select::All),
                    ("total_token_usage", Select::All),
                ]),
            ),
            ("usage", Select::All),
        ]),
    ),
]);

/// Forks copy and restamp parent history in a burst (0-40ms gaps); genuine
/// child usage follows a model turn (5s+ observed).
const FORK_COPY_MAX_GAP_MS: i64 = 1000;

/// `CodexTokenUsage`: non-negative integer counters whose parts fit their totals.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CodexUsage([i64; 6]);

const INPUT: usize = 0;
const CACHED_INPUT: usize = 1;
const CACHE_WRITE_INPUT: usize = 2;
const OUTPUT: usize = 3;
const REASONING_OUTPUT: usize = 4;
const TOTAL: usize = 5;
const FIELDS: [&str; 6] = [
    "input_tokens",
    "cached_input_tokens",
    "cache_write_input_tokens",
    "output_tokens",
    "reasoning_output_tokens",
    "total_tokens",
];

impl CodexUsage {
    fn checked(fields: [i64; 6]) -> Option<Self> {
        let valid = fields.iter().all(|&n| n >= 0)
            && fields[CACHED_INPUT] + fields[CACHE_WRITE_INPUT] <= fields[INPUT]
            && fields[REASONING_OUTPUT] <= fields[OUTPUT]
            && fields[TOTAL] >= fields[INPUT] + fields[OUTPUT];
        valid.then_some(Self(fields))
    }

    fn zip(self, other: Self, f: impl Fn(i64, i64) -> i64) -> [i64; 6] {
        std::array::from_fn(|k| f(self.0[k], other.0[k]))
    }

    fn requested(self) -> i64 {
        self.0[INPUT] + self.0[OUTPUT]
    }
}

const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

fn int(value: &Value) -> Option<i64> {
    let n = value.as_f64()?;
    (n.fract() == 0.0 && n.abs() <= MAX_SAFE_INTEGER).then_some(n as i64)
}

/// `readCodexTokenUsage`: input and output are required numbers; the other
/// counters default when absent, and every present one must be an integer.
fn read_usage(value: Option<&Value>) -> Option<CodexUsage> {
    let raw = value?.as_object()?;
    let input = raw.get("input_tokens").filter(|v| v.is_number())?;
    let output = raw.get("output_tokens").filter(|v| v.is_number())?;
    let (input, output) = (int(input)?, int(output)?);
    let optional = |key: &str, default: i64| match raw.get(key) {
        None => Some(default),
        Some(value) => int(value),
    };
    CodexUsage::checked([
        input,
        optional(FIELDS[CACHED_INPUT], 0)?,
        optional(FIELDS[CACHE_WRITE_INPUT], 0)?,
        output,
        optional(FIELDS[REASONING_OUTPUT], 0)?,
        optional(FIELDS[TOTAL], input + output)?,
    ])
}

fn advance(previous: Option<CodexUsage>, last: CodexUsage) -> Option<CodexUsage> {
    let base = previous.unwrap_or(CodexUsage([0; 6]));
    CodexUsage::checked(base.zip(last, |a, b| a + b))
}

/// What a request is billed as is fixed when it is read, not when a later
/// snapshot reconciles it.
#[derive(Clone, Debug, PartialEq)]
struct Attribution {
    timestamp_ms: i64,
    model: String,
    speed: Speed,
}

#[derive(Clone, Debug, PartialEq)]
struct UnreportedRequest {
    attribution: Attribution,
    usage: CodexUsage,
}

/// `CodexScanState`, carried across lines and across the resume point of a grown file.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct CodexState {
    model: String,
    speed: Speed,
    session_id: String,
    last_usage_signature: Option<CodexUsage>,
    last_cumulative_usage: Option<CodexUsage>,
    sequence_start_signature: Option<(i64, CodexUsage)>,
    latest_cumulative_at_ms: Option<i64>,
    /// `token_usage_record` usage since the last cumulative snapshot; empty is unset.
    unreported_requests: Vec<UnreportedRequest>,
    request_ledger_active: bool,
    malformed_record_timestamps: Vec<i64>,
    saw_session_meta: bool,
    suppressing_fork_copies: bool,
    fork_copy_anchor_ms: i64,
}

impl CodexState {
    pub(crate) fn malformed_records(&self) -> &[i64] {
        &self.malformed_record_timestamps
    }

    // Every move of the baseline dates it, so an older snapshot re-emitted later is never a rewind.
    fn date_baseline(&mut self, timestamp_ms: i64) {
        self.latest_cumulative_at_ms = Some(
            self.latest_cumulative_at_ms
                .unwrap_or(timestamp_ms)
                .max(timestamp_ms),
        );
    }

    // A zeroed baseline rebases the counters, so the sequence start measured against it is forgotten.
    fn rebase(&mut self, cumulative: CodexUsage, timestamp_ms: i64) {
        self.last_cumulative_usage = Some(cumulative);
        self.date_baseline(timestamp_ms);
        self.unreported_requests.clear();
        if cumulative.requested() == 0 {
            self.sequence_start_signature = None;
        }
    }

    // The first usage line past the copied burst ends suppression for the rest of the rollout.
    fn is_fork_copy(&mut self, timestamp_ms: i64) -> bool {
        if !self.suppressing_fork_copies {
            return false;
        }
        if timestamp_ms - self.fork_copy_anchor_ms < FORK_COPY_MAX_GAP_MS {
            self.fork_copy_anchor_ms = timestamp_ms;
            return true;
        }
        self.suppressing_fork_copies = false;
        self.last_usage_signature = None;
        false
    }

    fn note_malformed(&mut self, timestamp_ms: i64, count: usize) {
        self.malformed_record_timestamps
            .extend(std::iter::repeat_n(timestamp_ms, count));
    }

    fn attribution(&self, timestamp_ms: i64) -> Attribution {
        Attribution {
            timestamp_ms,
            model: self.model.clone(),
            speed: self.speed,
        }
    }

    fn record(
        &self,
        usage: CodexUsage,
        attribution: &Attribution,
        strings: &mut Interner,
    ) -> UsageRecord {
        let u = usage.0;
        UsageRecord {
            provider: Provider::Codex,
            timestamp_ms: attribution.timestamp_ms,
            model: strings.get(&attribution.model),
            session_id: strings.get(&self.session_id),
            totals: Totals {
                // Codex reports `input_tokens` inclusive of the cached portion.
                uncached_input: (u[INPUT] - u[CACHED_INPUT] - u[CACHE_WRITE_INPUT]) as u64,
                cached_input: u[CACHED_INPUT] as u64,
                cache_creation: u[CACHE_WRITE_INPUT] as u64,
                output: u[OUTPUT] as u64,
                // Reported inside output_tokens, surfaced separately for the token mix.
                reasoning: u[REASONING_OUTPUT] as u64,
            },
            cache_creation_1h: 0,
            reported_cost_usd: None,
            speed: attribution.speed,
            dedupe_key: None,
        }
    }
}

fn is_forked_session_meta(payload: &Map<String, Value>) -> bool {
    if payload.get("forked_from_id").is_some_and(Value::is_string) {
        return true;
    }
    object(payload.get("source"))
        .and_then(|source| object(source.get("subagent")))
        .and_then(|subagent| object(subagent.get("thread_spawn")))
        .is_some_and(|spawn| spawn.get("parent_thread_id").is_some_and(Value::is_string))
}

/// Missing, default and standard tiers bill as standard; fast aliases priority.
fn codex_speed(service_tier: Option<&Value>) -> Speed {
    match service_tier.and_then(Value::as_str) {
        Some("priority" | "fast") => Speed::Fast,
        Some("ultrafast") => Speed::Ultrafast,
        _ => Speed::Standard,
    }
}

/// An interrupted turn can end before a snapshot reports its last request. Bill
/// those requests only when the `token_usage_record`s since the previous snapshot
/// explain the whole gap; `last` is the final one.
fn unreported_requests(
    previous: Option<CodexUsage>,
    cumulative: CodexUsage,
    last: CodexUsage,
    pending: &[UnreportedRequest],
) -> Option<Vec<UnreportedRequest>> {
    let previous = previous?;
    let final_request = pending.last()?;
    let explained = (0..6).all(|k| {
        cumulative.0[k] - previous.0[k] == pending.iter().map(|r| r.usage.0[k]).sum::<i64>()
    });
    if !explained {
        return None;
    }
    let remainder = CodexUsage::checked(final_request.usage.zip(last, |a, b| a - b))?;
    let mut requests = pending[..pending.len() - 1].to_vec();
    requests.push(UnreportedRequest {
        attribution: final_request.attribution.clone(),
        usage: remainder,
    });
    requests.retain(|request| request.usage.requested() > 0);
    Some(requests)
}

/// A rewound snapshot vouches only for the request it reports, so the anonymous
/// requests read before it can be neither billed nor ruled out as its prefix.
fn discarded_requests(pending: &[UnreportedRequest], last: CodexUsage) -> usize {
    match pending.last() {
        None => 0,
        Some(final_request) => pending.len() - usize::from(final_request.usage == last),
    }
}

pub(crate) fn parse(
    parsed: &Value,
    state: &mut CodexState,
    strings: &mut Interner,
    out: &mut Vec<UsageRecord>,
) {
    let Some(record) = parsed.as_object() else {
        return;
    };
    let Some(payload) = object(record.get("payload")) else {
        return;
    };
    let record_type = record.get("type").and_then(Value::as_str);
    let payload_type = payload.get("type").and_then(Value::as_str);

    match record_type {
        Some("session_meta") => {
            // Only the first meta identifies this session; copied ancestor metas would misattribute.
            if state.saw_session_meta {
                return;
            }
            state.saw_session_meta = true;
            let id = match payload.get("id") {
                None | Some(Value::Null) => payload.get("session_id"),
                id => id,
            };
            if let Some(id) = string(id) {
                state.session_id = id.to_owned();
            }
            if let Some(timestamp_ms) = parse_timestamp_ms(record.get("timestamp")) {
                if is_forked_session_meta(payload) {
                    state.suppressing_fork_copies = true;
                    state.fork_copy_anchor_ms = timestamp_ms;
                }
            }
            return;
        }
        Some("turn_context") => {
            state.request_ledger_active = false;
            if let Some(model) = string(payload.get("model")) {
                state.model = model.to_owned();
            }
            return;
        }
        // Request ledgers include spending that context snapshots can omit.
        Some("token_usage_record") => {
            let timestamp_ms = parse_timestamp_ms(record.get("timestamp"));
            let usage = read_usage(payload.get("usage"));
            let (Some(timestamp_ms), Some(usage)) = (timestamp_ms, usage) else {
                return;
            };
            if state.model.is_empty() || state.is_fork_copy(timestamp_ms) {
                return;
            }
            match string(payload.get("response_id")).filter(|id| !id.is_empty()) {
                Some(response_id) => {
                    let pending = std::mem::take(&mut state.unreported_requests);
                    state.request_ledger_active = true;
                    for request in &pending {
                        state.last_cumulative_usage =
                            advance(state.last_cumulative_usage, request.usage);
                    }
                    state.last_cumulative_usage = advance(state.last_cumulative_usage, usage);
                    state.date_baseline(timestamp_ms);
                    for request in &pending {
                        out.push(state.record(request.usage, &request.attribution, strings));
                    }
                    let mut billed = state.record(usage, &state.attribution(timestamp_ms), strings);
                    let key = json!(["codex", state.session_id, response_id]).to_string();
                    billed.dedupe_key = Some(strings.get(&key));
                    out.push(billed);
                }
                None => {
                    state.request_ledger_active = false;
                    let attribution = state.attribution(timestamp_ms);
                    state
                        .unreported_requests
                        .push(UnreportedRequest { attribution, usage });
                }
            }
            return;
        }
        _ => {}
    }

    if payload_type == Some("thread_settings_applied") {
        if let Some(settings) = object(payload.get("thread_settings")) {
            state.speed = codex_speed(settings.get("service_tier"));
        }
        return;
    }
    if payload_type != Some("token_count") {
        return;
    }
    let Some(info) = object(payload.get("info")) else {
        return;
    };
    // Codex may re-emit these counters after the model or timestamp becomes available.
    let Some(timestamp_ms) = parse_timestamp_ms(record.get("timestamp")) else {
        return;
    };
    if state.model.is_empty() {
        return;
    }
    let last = read_usage(info.get("last_token_usage"));
    let has_cumulative = !matches!(info.get("total_token_usage"), None | Some(Value::Null));
    let cumulative = if has_cumulative {
        read_usage(info.get("total_token_usage"))
    } else {
        None
    };

    if state.is_fork_copy(timestamp_ms) {
        // Copied history is already billed in the parent, but establishes the child's baseline.
        if let Some(cumulative) = cumulative {
            state.rebase(cumulative, timestamp_ms);
        } else if let Some(last) = last.filter(|_| !has_cumulative) {
            if Some(last) != state.last_usage_signature {
                state.last_cumulative_usage = advance(state.last_cumulative_usage, last);
                state.date_baseline(timestamp_ms);
            }
        }
        state.last_usage_signature = last;
        return;
    }

    // Context snapshots can rewind on resume and omit compaction spending; identified requests are authoritative.
    if state.request_ledger_active {
        if let Some(cumulative) = cumulative {
            state.rebase(cumulative, timestamp_ms);
        }
        return;
    }

    let previous = state.last_cumulative_usage;
    let latest_cumulative_at_ms = state.latest_cumulative_at_ms;
    let pending = state.unreported_requests.clone();
    // A valid snapshot remains the next baseline even when its paired request is malformed.
    if let Some(cumulative) = cumulative {
        state.rebase(cumulative, timestamp_ms);
    }
    let Some(last) = last.filter(|_| !(has_cumulative && cumulative.is_none())) else {
        state.note_malformed(timestamp_ms, 1);
        return;
    };

    // Zero-component counters report context size, not a request.
    if last.requested() == 0 {
        state.last_usage_signature = None;
        return;
    }
    if cumulative.is_some() && previous.is_some() && cumulative == previous {
        return;
    }
    if last.0[TOTAL] != last.requested() {
        state.note_malformed(timestamp_ms, 1);
        return;
    }

    let mut unreported = Vec::new();
    if let Some(cumulative) = cumulative {
        // A session resumed in a new Codex process restarts its cumulative counters at this request.
        let restarted = cumulative == last;
        let sequence_start = (timestamp_ms, last);
        // Only the same event is a replay; a later request can restart with identical counters.
        if restarted && Some(sequence_start) == state.sequence_start_signature {
            state.last_cumulative_usage = previous;
            // The retained baseline keeps its own age; one of unknown age must not take the replay's.
            if latest_cumulative_at_ms.is_none() {
                state.latest_cumulative_at_ms = None;
            }
            return;
        }
        // Forks and continuations can inherit totals without copying a snapshot, and a later
        // request can continue from an earlier one; a re-emitted old snapshot is not later.
        let lowered = previous.is_some_and(|p| (0..6).any(|k| cumulative.0[k] < p.0[k]));
        let rewound = lowered && latest_cumulative_at_ms.is_some_and(|at| timestamp_ms > at);
        let reconciled = match previous {
            Some(previous) if !rewound => {
                (0..6).all(|k| cumulative.0[k] - previous.0[k] == last.0[k])
            }
            _ => CodexUsage::checked(cumulative.zip(last, |a, b| a - b)).is_some(),
        };
        if !restarted && !reconciled {
            match unreported_requests(previous, cumulative, last, &pending) {
                Some(bridged) => unreported = bridged,
                None => {
                    // A rejected snapshot from before the baseline's time is a replay, not the
                    // next baseline. At the baseline's own time only lower counters are one.
                    let replayed = latest_cumulative_at_ms.is_some_and(|at| {
                        timestamp_ms < at
                            || (timestamp_ms == at && lowered && cumulative.requested() > 0)
                    });
                    if replayed {
                        state.last_cumulative_usage = previous;
                        if !pending.is_empty() {
                            state.unreported_requests = pending;
                        }
                    }
                    state.note_malformed(timestamp_ms, 1);
                    return;
                }
            }
        } else if !restarted && rewound {
            state.note_malformed(timestamp_ms, discarded_requests(&pending, last));
        }
        if restarted {
            state.sequence_start_signature = Some(sequence_start);
        }
    } else {
        if Some(last) == state.last_usage_signature {
            return;
        }
        // Advance expected totals for billed legacy requests so a cumulative re-emission is stale.
        let Some(advanced) = advance(previous, last) else {
            state.note_malformed(timestamp_ms, 1);
            return;
        };
        state.last_cumulative_usage = Some(advanced);
        state.date_baseline(timestamp_ms);
    }
    state.last_usage_signature = Some(last);

    for request in &unreported {
        out.push(state.record(request.usage, &request.attribution, strings));
    }
    out.push(state.record(last, &state.attribution(timestamp_ms), strings));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage::project::project;

    fn meta() -> Value {
        json!({"type":"session_meta","timestamp":"2026-08-01T10:00:00Z",
            "payload":{"type":"session_meta","id":"codex-session-1","model_provider":"openai"}})
    }

    fn model(name: &str) -> Value {
        json!({"type":"turn_context","timestamp":"2026-08-01T10:00:01Z",
            "payload":{"type":"turn_context","model":name}})
    }

    fn tier(service_tier: &str) -> Value {
        json!({"type":"event_msg","timestamp":"2026-08-01T10:00:01Z",
            "payload":{"type":"thread_settings_applied","thread_settings":{"service_tier":service_tier}}})
    }

    fn usage(input: i64, cached: i64, output: i64) -> Value {
        json!({"input_tokens":input,"cached_input_tokens":cached,"output_tokens":output,
            "reasoning_output_tokens":0,"total_tokens":input + output})
    }

    fn count(second: u32, last: Value, total: Option<Value>) -> Value {
        let mut info = json!({"last_token_usage": last});
        if let Some(total) = total {
            info["total_token_usage"] = total;
        }
        json!({"type":"event_msg","timestamp":format!("2026-08-01T10:00:{second:02}Z"),
            "payload":{"type":"token_count","info":info}})
    }

    fn run(lines: &[Value]) -> (Vec<UsageRecord>, CodexState) {
        let mut state = CodexState::default();
        let mut out = Vec::new();
        let mut strings = Interner::default();
        for line in lines {
            let projected = project(&line.to_string(), &SELECT).unwrap();
            parse(&projected, &mut state, &mut strings, &mut out);
        }
        (out, state)
    }

    #[test]
    fn carries_model_tier_and_session_onto_token_counts() {
        let (out, _) = run(&[
            meta(),
            model("gpt-5.2-codex"),
            tier("priority"),
            count(5, usage(100, 40, 9), None),
        ]);
        assert_eq!(out.len(), 1);
        assert_eq!(&*out[0].model, "gpt-5.2-codex");
        assert_eq!(out[0].speed, Speed::Fast);
        assert_eq!(&*out[0].session_id, "codex-session-1");
        assert_eq!(out[0].totals.uncached_input, 60);
        assert_eq!(out[0].totals.cached_input, 40);
    }

    #[test]
    fn bills_cumulative_deltas_once_and_drops_repeated_snapshots() {
        let (out, state) = run(&[
            meta(),
            model("gpt-5.2-codex"),
            count(5, usage(100, 0, 10), Some(usage(100, 0, 10))),
            // The same snapshot re-emitted at a stream boundary is not a new request.
            count(5, usage(100, 0, 10), Some(usage(100, 0, 10))),
            count(8, usage(50, 0, 5), Some(usage(150, 0, 15))),
        ]);
        let outputs: Vec<u64> = out.iter().map(|r| r.totals.output).collect();
        assert_eq!(outputs, [10, 5]);
        assert!(state.malformed_records().is_empty());
    }

    #[test]
    fn drops_a_legacy_duplicate_and_counts_an_inconsistent_snapshot_as_malformed() {
        let (out, state) = run(&[
            meta(),
            model("gpt-5.2-codex"),
            count(5, usage(100, 0, 9), None),
            count(5, usage(100, 0, 9), None),
            count(8, usage(100, 0, 21), None),
            // Lower cumulative counters that cannot hold the request.
            count(9, usage(10, 0, 1), Some(usage(5, 0, 1))),
        ]);
        let outputs: Vec<u64> = out.iter().map(|r| r.totals.output).collect();
        assert_eq!(outputs, [9, 21]);
        assert_eq!(state.malformed_records().len(), 1);
    }

    #[test]
    fn bills_identified_ledger_records_with_a_dedupe_key() {
        let ledger = |second: u32, id: &str, output: i64| {
            json!({"type":"token_usage_record","timestamp":format!("2026-08-01T10:00:{second:02}Z"),
                "payload":{"response_id":id,"usage":usage(100, 0, output)}})
        };
        let (out, _) = run(&[
            meta(),
            model("gpt-6-sol"),
            ledger(5, "resp_1", 7),
            // Snapshots after a ledger are context reports, not requests.
            count(6, usage(100, 0, 7), Some(usage(100, 0, 7))),
            ledger(9, "resp_2", 3),
        ]);
        let keys: Vec<_> = out.iter().map(|r| r.dedupe_key.as_deref()).collect();
        assert_eq!(
            keys,
            [
                Some(r#"["codex","codex-session-1","resp_1"]"#),
                Some(r#"["codex","codex-session-1","resp_2"]"#)
            ]
        );
    }

    #[test]
    fn skips_history_a_fork_copies_from_its_parent() {
        let forked = json!({"type":"session_meta","timestamp":"2026-08-01T10:00:00Z",
            "payload":{"type":"session_meta","id":"child","forked_from_id":"parent"}});
        let copied = json!({"type":"event_msg","timestamp":"2026-08-01T10:00:00.020Z",
            "payload":{"type":"token_count","info":{"last_token_usage":usage(100, 0, 9),
                "total_token_usage":usage(100, 0, 9)}}});
        let (out, _) = run(&[
            forked,
            model("gpt-5.2-codex"),
            copied,
            count(30, usage(10, 0, 2), Some(usage(110, 0, 11))),
        ]);
        let outputs: Vec<u64> = out.iter().map(|r| r.totals.output).collect();
        assert_eq!(outputs, [2]);
    }

    #[test]
    fn rejects_counters_that_are_not_valid_usage() {
        assert_eq!(
            read_usage(Some(&json!({"input_tokens":1.5,"output_tokens":1}))),
            None
        );
        assert_eq!(
            read_usage(Some(
                &json!({"input_tokens":1,"output_tokens":1,"cached_input_tokens":2})
            )),
            None
        );
        assert_eq!(
            read_usage(Some(&json!({"input_tokens":3,"output_tokens":1}))),
            Some(CodexUsage([3, 0, 0, 1, 0, 4]))
        );
    }
}

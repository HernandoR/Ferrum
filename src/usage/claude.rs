//! Claude Code transcript usage (`provider/Drivers/claudeUsage.ts`).
use super::project::Select;
use super::record::{
    object, parse_timestamp_ms, string, token_count, Interner, Provider, Speed, Totals, UsageRecord,
};
use serde_json::{Map, Value};

/// Claude Code uses this model for local placeholders that never reached the API.
const SYNTHETIC_MODEL: &str = "<synthetic>";

pub(crate) const MARKERS: &[&[u8]] = &[b"\"usage\""];

pub(crate) static SELECT: Select = Select::Fields(&[
    ("type", Select::All),
    ("timestamp", Select::All),
    ("requestId", Select::All),
    ("sessionId", Select::All),
    ("costUSD", Select::All),
    (
        "message",
        Select::Fields(&[
            ("id", Select::All),
            ("model", Select::All),
            ("usage", Select::All),
        ]),
    ),
]);

fn cache_creation_1h(usage: &Map<String, Value>) -> u64 {
    object(usage.get("cache_creation")).map_or(0, |split| {
        token_count(split.get("ephemeral_1h_input_tokens"))
    })
}

fn totals(usage: &Map<String, Value>) -> Totals {
    Totals {
        uncached_input: token_count(usage.get("input_tokens")),
        cached_input: token_count(usage.get("cache_read_input_tokens")),
        cache_creation: token_count(usage.get("cache_creation_input_tokens")),
        output: token_count(usage.get("output_tokens")),
        // Anthropic folds thinking tokens into output and does not break them out.
        reasoning: 0,
    }
}

/// Claude Code repeats a message's dedupe key for each assistant content block;
/// the aggregator counts each key once, by the maximum of each token channel.
pub(crate) fn parse(parsed: &Value, strings: &mut Interner, out: &mut Vec<UsageRecord>) {
    let Some(record) = parsed.as_object() else {
        return;
    };
    if record.get("type").and_then(Value::as_str) != Some("assistant") {
        return;
    }
    let Some(message) = object(record.get("message")) else {
        return;
    };
    let Some(usage) = object(message.get("usage")) else {
        return;
    };
    let Some(timestamp_ms) = parse_timestamp_ms(record.get("timestamp")) else {
        return;
    };
    let model = string(message.get("model")).unwrap_or("");
    if model.is_empty() || model == SYNTHETIC_MODEL {
        return;
    }
    let message_id = string(message.get("id"));
    let request_id = string(record.get("requestId"));
    let dedupe_key = (message_id.is_some() || request_id.is_some())
        .then(|| format!("{}:{}", message_id.unwrap_or(""), request_id.unwrap_or("")));
    let session_id = strings.get(string(record.get("sessionId")).unwrap_or(""));
    let speed = if usage.get("speed").and_then(Value::as_str) == Some("fast") {
        Speed::Fast
    } else {
        Speed::Standard
    };
    out.push(UsageRecord {
        provider: Provider::Claude,
        timestamp_ms,
        model: strings.get(model),
        session_id: session_id.clone(),
        totals: totals(usage),
        cache_creation_1h: cache_creation_1h(usage),
        reported_cost_usd: record.get("costUSD").and_then(Value::as_f64),
        speed,
        dedupe_key: dedupe_key.as_deref().map(|key| strings.get(key)),
    });

    // Top-level `usage` is the executor's alone. Advisor calls run on another
    // model at its own rates and appear only in `iterations`.
    let Some(iterations) = usage.get("iterations").and_then(Value::as_array) else {
        return;
    };
    for (index, iteration) in iterations.iter().enumerate() {
        let Some(advisor) = object(Some(iteration)) else {
            continue;
        };
        if advisor.get("type").and_then(Value::as_str) != Some("advisor_message") {
            continue;
        }
        let advisor_model = string(advisor.get("model")).unwrap_or("");
        if advisor_model.is_empty() || advisor_model == SYNTHETIC_MODEL {
            continue;
        }
        out.push(UsageRecord {
            provider: Provider::Claude,
            timestamp_ms,
            model: strings.get(advisor_model),
            session_id: session_id.clone(),
            totals: totals(advisor),
            cache_creation_1h: cache_creation_1h(advisor),
            reported_cost_usd: None,
            speed,
            dedupe_key: dedupe_key
                .as_deref()
                .map(|key| strings.get(&format!("{key}:advisor:{index}"))),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage::project::project;
    use serde_json::json;

    fn records(line: Value) -> Vec<UsageRecord> {
        let mut out = Vec::new();
        let projected = project(&line.to_string(), &SELECT).unwrap();
        parse(&projected, &mut Interner::default(), &mut out);
        out
    }

    #[test]
    fn reads_an_assistant_message_and_its_advisor_calls() {
        let out = records(json!({
            "type":"assistant","timestamp":"2026-08-01T10:00:00Z","requestId":"req_1",
            "sessionId":"session-1","costUSD":0.5,
            "message":{"id":"msg_1","model":"claude-fable-5","content":[{"type":"text","text":"hi"}],
                "usage":{"input_tokens":10,"output_tokens":5.7,"cache_read_input_tokens":100,
                    "cache_creation_input_tokens":20,"cache_creation":{"ephemeral_1h_input_tokens":8},
                    "speed":"fast",
                    "iterations":[{"type":"message"},{"type":"advisor_message","model":"claude-opus-5",
                        "input_tokens":3,"output_tokens":4}]}}
        }));
        assert_eq!(out.len(), 2);
        let executor = &out[0];
        assert_eq!(&*executor.model, "claude-fable-5");
        assert_eq!(executor.dedupe_key.as_deref(), Some("msg_1:req_1"));
        assert_eq!(
            executor.totals,
            Totals {
                uncached_input: 10,
                cached_input: 100,
                cache_creation: 20,
                output: 5,
                reasoning: 0
            }
        );
        assert_eq!(executor.cache_creation_1h, 8);
        assert_eq!(executor.reported_cost_usd, Some(0.5));
        assert_eq!(executor.speed, Speed::Fast);
        let advisor = &out[1];
        assert_eq!(&*advisor.model, "claude-opus-5");
        assert_eq!(advisor.dedupe_key.as_deref(), Some("msg_1:req_1:advisor:1"));
        assert_eq!(advisor.reported_cost_usd, None);
        assert_eq!(advisor.speed, Speed::Fast);
        assert_eq!(advisor.totals.output, 4);
    }

    #[test]
    fn skips_placeholders_and_lines_without_usage() {
        let base = json!({"type":"assistant","timestamp":"2026-08-01T10:00:00Z",
            "message":{"model":"<synthetic>","usage":{"input_tokens":1}}});
        assert!(records(base).is_empty());
        assert!(
            records(json!({"type":"user","timestamp":"2026-08-01T10:00:00Z",
            "message":{"model":"m","usage":{}}}))
            .is_empty()
        );
        assert!(records(json!({"type":"assistant","timestamp":"bad",
            "message":{"model":"m","usage":{}}}))
        .is_empty());
        let unkeyed = records(
            json!({"type":"assistant","timestamp":"2026-08-01T10:00:00Z",
            "message":{"model":"m","usage":{"input_tokens":1}}}),
        );
        assert_eq!(unkeyed[0].dedupe_key, None);
        assert_eq!(&*unkeyed[0].session_id, "");
    }
}

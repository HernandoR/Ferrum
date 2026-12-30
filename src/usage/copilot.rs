//! GitHub Copilot stores model calls as session.usage_record events.
//! Forks copy the event id and original session. Keep both for deduplication.
use super::project::Select;
use super::record::{
    parse_timestamp_ms, token_count, Interner, Provider, Speed, Totals, UsageRecord,
};
use serde_json::Value;
use std::sync::{Arc, LazyLock};

pub(crate) const MARKERS: &[&[u8]] = &[b"\"session.usage_record\""];
pub(crate) static SELECT: Select = Select::Fields(&[
    ("type", Select::All),
    ("id", Select::All),
    ("timestamp", Select::All),
    (
        "data",
        Select::Fields(&[(
            "usage",
            Select::Fields(&[
                (
                    "accounting",
                    Select::Fields(&[("sourceSessionId", Select::All)]),
                ),
                ("model", Select::All),
                ("inputTokens", Select::All),
                ("outputTokens", Select::All),
                ("cacheReadTokens", Select::All),
                ("cacheWriteTokens", Select::All),
                ("reasoningTokens", Select::All),
            ]),
        )]),
    ),
]);

pub(crate) fn parse(event: &Value, strings: &mut Interner, out: &mut Vec<UsageRecord>) {
    if event["type"] != "session.usage_record" {
        return;
    }
    let usage = &event["data"]["usage"];
    let (Some(id), Some(timestamp_ms), Some(session), Some(model)) = (
        event["id"].as_str().filter(|s| !s.is_empty()),
        parse_timestamp_ms(event.get("timestamp")),
        usage["accounting"]["sourceSessionId"]
            .as_str()
            .filter(|s| !s.is_empty()),
        usage["model"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    ) else {
        return;
    };
    let tokens = |key: &str| token_count(usage.get(key));
    let input = tokens("inputTokens");
    let output = tokens("outputTokens");
    if input == 0 && output == 0 {
        return;
    }
    let cached_input = tokens("cacheReadTokens").min(input);
    let cache_creation = tokens("cacheWriteTokens").min(input - cached_input);
    out.push(UsageRecord {
        provider: Provider::Copilot,
        timestamp_ms,
        model: strings.get(model),
        session_id: strings.get(session),
        totals: Totals {
            uncached_input: input - cached_input - cache_creation,
            cached_input,
            cache_creation,
            output,
            reasoning: tokens("reasoningTokens").min(output),
        },
        cache_creation_1h: 0,
        reported_cost_usd: None,
        speed: Speed::Standard,
        dedupe_key: Some(strings.get(&format!("githubCopilot:{id}"))),
    });
}

/// Keep the CLI's dotted Claude version for display and use the API spelling
/// only when looking up prices.
pub(super) fn rate_model(model: &Arc<str>) -> Arc<str> {
    static DOTTED: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"^(claude-[a-z]+-\d+)\.(\d+)(-|$)").unwrap());
    match DOTTED.replace(model, "${1}-${2}${3}") {
        std::borrow::Cow::Borrowed(_) => model.clone(),
        std::borrow::Cow::Owned(s) => Arc::from(s),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn copilot_bills_cache_and_reasoning_once_and_keeps_copied_event_ids() {
        let event = json!({"type":"session.usage_record","id":"evt","timestamp":"2026-06-01T12:00:00Z","data":{"usage":{
            "accounting":{"sourceSessionId":"parent"},"model":"claude-sonnet-4.6","inputTokens":100,"outputTokens":25,
            "cacheReadTokens":60,"cacheWriteTokens":12,"reasoningTokens":7
        }}});
        let mut out = Vec::new();
        let mut names = Interner::default();
        parse(&event, &mut names, &mut out);
        let call = &out[0];
        assert_eq!(call.totals.total(), 125);
        assert_eq!(call.totals.uncached_input, 28);
        assert_eq!(call.totals.reasoning, 7);
        assert_eq!(&*rate_model(&call.model), "claude-sonnet-4-6");
        assert_eq!(&*call.session_id, "parent");
        assert_eq!(call.dedupe_key.as_deref(), Some("githubCopilot:evt"));
    }
}

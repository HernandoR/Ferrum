//! One billed model request read from a transcript, and the JSON helpers the
//! transcript parsers share (`provider-core/server/usage.ts`).
use serde_json::{json, Map, Value};
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Provider {
    Claude,
    Codex,
    Copilot,
}

impl Provider {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Copilot => "githubCopilot",
        }
    }
}

/// `UsageTokenTotals`. Reasoning is already part of output.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct Totals {
    pub uncached_input: u64,
    pub cached_input: u64,
    pub cache_creation: u64,
    pub output: u64,
    pub reasoning: u64,
}

impl Totals {
    pub(crate) fn add(&mut self, other: &Totals) {
        self.uncached_input += other.uncached_input;
        self.cached_input += other.cached_input;
        self.cache_creation += other.cache_creation;
        self.output += other.output;
        self.reasoning += other.reasoning;
    }

    pub(crate) fn prompt(&self) -> u64 {
        self.uncached_input + self.cached_input + self.cache_creation
    }

    /// `totalTokens`: reasoning is a subset of output and is not added again.
    pub(crate) fn total(&self) -> u64 {
        self.prompt() + self.output
    }

    pub(crate) fn to_json(self) -> Value {
        json!({
            "uncachedInputTokens": self.uncached_input,
            "cachedInputTokens": self.cached_input,
            "cacheCreationTokens": self.cache_creation,
            "outputTokens": self.output,
            "reasoningTokens": self.reasoning,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Speed {
    #[default]
    Standard,
    Fast,
    Ultrafast,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct UsageRecord {
    pub provider: Provider,
    pub timestamp_ms: i64,
    pub model: Arc<str>,
    pub session_id: Arc<str>,
    pub totals: Totals,
    /// The part of `totals.cache_creation` written with a 1-hour TTL.
    pub cache_creation_1h: u64,
    pub reported_cost_usd: Option<f64>,
    pub speed: Speed,
    pub dedupe_key: Option<Arc<str>>,
}

/// Shares the model, session and key strings a transcript repeats on every line.
#[derive(Default)]
pub(crate) struct Interner(HashMap<Box<str>, Arc<str>>);

impl Interner {
    pub(crate) fn get(&mut self, value: &str) -> Arc<str> {
        if let Some(shared) = self.0.get(value) {
            return shared.clone();
        }
        let shared: Arc<str> = Arc::from(value);
        self.0.insert(value.into(), shared.clone());
        shared
    }
}

/// `tokenCount`: a positive finite number, truncated; anything else is 0.
pub(crate) fn token_count(value: Option<&Value>) -> u64 {
    match value.and_then(Value::as_f64) {
        Some(n) if n.is_finite() && n > 0.0 => n.trunc() as u64,
        _ => 0,
    }
}

/// `typeof value === "string" ? value : null`.
pub(crate) fn string(value: Option<&Value>) -> Option<&str> {
    value.and_then(Value::as_str)
}

static EMPTY: LazyLock<Map<String, Value>> = LazyLock::new(Map::new);

/// `typeof value === "object" && value !== null`: an array passes as an object
/// without the keys a parser looks up.
pub(crate) fn object(value: Option<&Value>) -> Option<&Map<String, Value>> {
    match value {
        Some(Value::Object(map)) => Some(map),
        Some(Value::Array(_)) => Some(&EMPTY),
        _ => None,
    }
}

/// `parseTimestampMs`: `Date.parse` of a string.
pub(crate) fn parse_timestamp_ms(value: Option<&Value>) -> Option<i64> {
    value.and_then(Value::as_str).and_then(parse_iso_ms)
}

/// The ISO 8601 forms `Date.parse` accepts: a date, or a date and time with an
/// optional fraction and a `Z` or `±HH:MM` offset. A time without an offset is
/// read as UTC.
pub(crate) fn parse_iso_ms(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    let digits = |range: std::ops::Range<usize>| -> Option<i64> {
        let slice = b.get(range)?;
        slice.iter().try_fold(0i64, |acc, &c| {
            c.is_ascii_digit().then(|| acc * 10 + i64::from(c - b'0'))
        })
    };
    let year = digits(0..4)?;
    if b.get(4) != Some(&b'-') || b.get(7) != Some(&b'-') {
        return None;
    }
    let (month, day) = (digits(5..7)?, digits(8..10)?);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if b.len() == 10 {
        return Some(days * 86_400_000);
    }
    if !matches!(b.get(10), Some(b'T' | b't' | b' ')) || b.get(13) != Some(&b':') {
        return None;
    }
    let (hour, minute) = (digits(11..13)?, digits(14..16)?);
    let mut i = 16;
    let mut second = 0;
    let mut millis = 0;
    if b.get(i) == Some(&b':') {
        second = digits(17..19)?;
        i = 19;
        if b.get(i) == Some(&b'.') {
            i += 1;
            let start = i;
            while b.get(i).is_some_and(u8::is_ascii_digit) {
                if i - start < 3 {
                    millis = millis * 10 + i64::from(b[i] - b'0');
                }
                i += 1;
            }
            if i == start {
                return None;
            }
            for _ in (i - start)..3 {
                millis *= 10;
            }
        }
    }
    if hour > 24
        || minute > 59
        || second > 59
        || (hour == 24 && (minute, second, millis) != (0, 0, 0))
    {
        return None;
    }
    let offset_minutes = match b.get(i) {
        None => 0,
        Some(b'Z' | b'z') if i + 1 == b.len() => 0,
        Some(&sign @ (b'+' | b'-')) if b.len() == i + 6 && b[i + 3] == b':' => {
            let (h, m) = (digits(i + 1..i + 3)?, digits(i + 4..i + 6)?);
            if h > 23 || m > 59 {
                return None;
            }
            let minutes = h * 60 + m;
            if sign == b'+' {
                minutes
            } else {
                -minutes
            }
        }
        _ => return None,
    };
    Some(days * 86_400_000 + ((hour * 60 + minute - offset_minutes) * 60 + second) * 1000 + millis)
}

/// Days since 1970-01-01 of a proleptic Gregorian date; an overlong day rolls
/// into the next month as `Date` does.
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_timestamps_transcripts_write() {
        assert_eq!(parse_iso_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_iso_ms("2026-08-07T04:05:13.944Z"),
            Some(1_786_075_513_944)
        );
        assert_eq!(
            parse_iso_ms("2026-08-07T12:05:13.9441+08:00"),
            parse_iso_ms("2026-08-07T04:05:13.944Z")
        );
        assert_eq!(parse_iso_ms("2026-08-07"), Some(1_786_060_800_000));
        assert_eq!(parse_iso_ms("not a date"), None);
        assert_eq!(parse_iso_ms("2026-13-01T00:00:00Z"), None);
    }
}

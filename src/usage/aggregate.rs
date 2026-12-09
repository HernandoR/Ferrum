//! Window filtering, model filters and aliases, and per-(day, hour, provider,
//! model, source) buckets (`usage/usageAggregation.ts`).
use super::pricing::{CategoryCost, CostSource, Pricer, RateTable};
use super::record::{Provider, Speed, Totals, UsageRecord};
use chrono::{Datelike, TimeZone};
use indexmap::IndexMap;
use serde_json::{json, Map, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

const QUARTER_HOUR_MS: i64 = 15 * 60 * 1000;
pub(crate) const HOUR_MS: i64 = 60 * 60 * 1000;

/// A calendar day as `YYYYMMDD`, which orders as the day string does.
pub(crate) type Day = u32;

pub(crate) fn parse_day(text: &str) -> Option<Day> {
    let b = text.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let mut day = 0u32;
    for (i, &c) in b.iter().enumerate() {
        if i == 4 || i == 7 {
            continue;
        }
        if !c.is_ascii_digit() {
            return None;
        }
        day = day * 10 + u32::from(c - b'0');
    }
    Some(day)
}

pub(crate) fn format_day(day: Day) -> String {
    format!(
        "{:04}-{:02}-{:02}",
        day / 10_000,
        day / 100 % 100,
        day % 100
    )
}

/// The calendar day of an instant in the requested IANA zone; an unknown zone
/// falls back to UTC, as `Intl.DateTimeFormat` construction does.
pub(crate) struct DayFormatter {
    zone: chrono_tz::Tz,
    // Quarter-hour slots avoid a zone conversion per record; a slot split by
    // midnight in a fixed-offset zone is formatted exactly.
    slots: HashMap<i64, Option<Day>>,
}

impl DayFormatter {
    pub(crate) fn new(time_zone: &str) -> Self {
        Self {
            zone: time_zone.parse().unwrap_or(chrono_tz::UTC),
            slots: HashMap::new(),
        }
    }

    fn exact(&self, timestamp_ms: i64) -> Option<Day> {
        let local = self
            .zone
            .timestamp_millis_opt(timestamp_ms)
            .single()?
            .date_naive();
        let year = u32::try_from(local.year()).ok().filter(|y| *y <= 9999)?;
        Some(year * 10_000 + local.month() * 100 + local.day())
    }

    pub(crate) fn day(&mut self, timestamp_ms: i64) -> Option<Day> {
        let slot = timestamp_ms.div_euclid(QUARTER_HOUR_MS);
        let cached = match self.slots.get(&slot) {
            Some(cached) => *cached,
            None => {
                let first = self.exact(slot * QUARTER_HOUR_MS);
                let last = self.exact((slot + 1) * QUARTER_HOUR_MS - 1);
                let day = if first == last { first } else { None };
                self.slots.insert(slot, day);
                day
            }
        };
        cached.or_else(|| self.exact(timestamp_ms))
    }
}

/// The requested range: whole days, or with `resolution: "hour"` exact instants.
#[derive(Clone, Debug)]
pub(crate) struct Window {
    pub time_zone: String,
    pub since_day: Day,
    pub until_day: Day,
    pub hourly: Option<(i64, i64)>,
}

impl Window {
    /// `usageTimestampFilter`.
    pub(crate) fn contains(&self, days: &mut DayFormatter, timestamp_ms: i64) -> bool {
        if let Some((since, until)) = self.hourly {
            return timestamp_ms >= since && timestamp_ms < until;
        }
        days.day(timestamp_ms)
            .is_some_and(|day| day >= self.since_day && day <= self.until_day)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ModelSelector {
    pub provider: Option<String>,
    pub model: String,
}

impl ModelSelector {
    fn key(&self) -> String {
        json!([self.provider, self.model]).to_string()
    }

    fn matches(&self, provider: Provider, model: &str) -> bool {
        self.model == model
            && self
                .provider
                .as_deref()
                .is_none_or(|p| p == provider.as_str())
    }

    fn to_json(&self) -> Value {
        let mut out = Map::new();
        if let Some(provider) = &self.provider {
            out.insert("provider".into(), json!(provider));
        }
        out.insert("model".into(), json!(self.model));
        Value::Object(out)
    }
}

/// Keeps records matching `include` (all when absent) and not matching `exclude`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ModelFilter {
    pub include: Option<Vec<ModelSelector>>,
    pub exclude: Option<Vec<ModelSelector>>,
}

fn selectors(value: &Value) -> Option<Vec<ModelSelector>> {
    let list = value.as_array()?;
    Some(
        list.iter()
            .filter_map(|selector| {
                let model = selector.get("model")?.as_str()?.trim();
                (!model.is_empty()).then(|| ModelSelector {
                    provider: selector
                        .get("provider")
                        .and_then(Value::as_str)
                        .map(|p| p.trim().to_owned()),
                    model: model.to_owned(),
                })
            })
            .collect(),
    )
}

// Code-unit order, so servers in different locales echo the same form.
fn canonical_selectors(list: Vec<ModelSelector>) -> Vec<ModelSelector> {
    let mut by_key: IndexMap<String, ModelSelector> = IndexMap::new();
    for selector in list {
        by_key.insert(selector.key(), selector);
    }
    by_key.sort_keys();
    by_key.into_values().collect()
}

impl ModelFilter {
    /// `canonicalModelFilter`: equal filters get one form, so clients can compare echoed filters.
    pub(crate) fn canonical(value: Option<&Value>) -> Option<Self> {
        let value = value?.as_object()?;
        let include = value.get("include").and_then(selectors);
        let exclude = value
            .get("exclude")
            .and_then(selectors)
            .filter(|list| !list.is_empty())
            .map(canonical_selectors);
        if include.is_none() && exclude.is_none() {
            return None;
        }
        Some(Self {
            include: include.map(canonical_selectors),
            exclude,
        })
    }

    /// Matches original IDs, so an alias cannot pull excluded usage into a kept model.
    pub(crate) fn keeps(&self, record: &UsageRecord) -> bool {
        let model = record.model.trim();
        let matches = |list: &Vec<ModelSelector>| {
            list.iter()
                .any(|selector| selector.matches(record.provider, model))
        };
        self.include.as_ref().is_none_or(matches) && !self.exclude.as_ref().is_some_and(matches)
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut out = Map::new();
        if let Some(include) = &self.include {
            out.insert(
                "include".into(),
                include.iter().map(ModelSelector::to_json).collect(),
            );
        }
        if let Some(exclude) = &self.exclude {
            out.insert(
                "exclude".into(),
                exclude.iter().map(ModelSelector::to_json).collect(),
            );
        }
        Value::Object(out)
    }
}

/// `resolveModelAliases`: follows alias chains to their end; a chain that loops maps nowhere.
pub(crate) fn resolve_model_aliases(aliases: &Value) -> HashMap<String, String> {
    let aliases: IndexMap<&str, &str> = aliases
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(model, target)| Some((model.as_str(), target.as_str()?)))
        .collect();
    let mut memo: HashMap<&str, Option<&str>> = HashMap::new();
    for &model in aliases.keys() {
        if memo.contains_key(model) {
            continue;
        }
        let mut path = Vec::new();
        let mut target = model;
        while let Some(&next) = aliases.get(target) {
            if memo.contains_key(target) {
                break;
            }
            path.push(target);
            // None marks both the active walk and paths that end in a cycle.
            memo.insert(target, None);
            target = next;
        }
        let terminal = if aliases.contains_key(target) {
            memo.get(target).copied().flatten()
        } else {
            Some(target)
        };
        for alias in path {
            memo.insert(alias, terminal);
        }
    }
    memo.into_iter()
        .filter_map(|(model, target)| Some((model.to_owned(), target?.to_owned())))
        .collect()
}

#[derive(Default)]
struct Bucket {
    totals: Totals,
    cost_usd: f64,
    cache_savings_usd: f64,
    category_cost_usd: Option<CategoryCost>,
    fast_cost_usd: f64,
    ultrafast_cost_usd: f64,
    speed_premium_usd: f64,
    records: u64,
    unpriced_records: u64,
    unpriced_tokens: u64,
    provider_reported_records: u64,
    sessions: HashSet<Arc<str>>,
}

impl Bucket {
    fn accumulate(&mut self, record: &UsageRecord, pricer: &mut Pricer) {
        let priced = pricer.price(record);
        self.totals.add(&record.totals);
        self.cost_usd += priced.cost_usd;
        if let Some(add) = priced.category_cost_usd {
            self.category_cost_usd.get_or_insert_default().add(&add);
        }
        match record.speed {
            Speed::Fast => self.fast_cost_usd += priced.cost_usd,
            Speed::Ultrafast => self.ultrafast_cost_usd += priced.cost_usd,
            Speed::Standard => {}
        }
        self.speed_premium_usd += priced.speed_premium_usd;
        self.cache_savings_usd += priced.cache_savings_usd;
        self.records += 1;
        match priced.cost_source {
            CostSource::Unpriced => {
                self.unpriced_records += 1;
                self.unpriced_tokens += record.totals.total();
            }
            CostSource::ProviderReported => self.provider_reported_records += 1,
            CostSource::ModelPriced => {}
        }
    }

    fn cost_source(&self) -> CostSource {
        if self.unpriced_records == self.records {
            CostSource::Unpriced
        } else if self.provider_reported_records == self.records {
            CostSource::ProviderReported
        } else {
            CostSource::ModelPriced
        }
    }
}

/// Partial copies share a billed message's key: keep each token channel's
/// maximum and the larger reported cost, and the first copy's time, model,
/// session and speed so it stays in its bucket.
pub(crate) fn merge_usage_copies(held: &UsageRecord, copy: &UsageRecord) -> UsageRecord {
    let reported_cost_usd = match (held.reported_cost_usd, copy.reported_cost_usd) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    let (a, b) = (&held.totals, &copy.totals);
    UsageRecord {
        totals: Totals {
            uncached_input: a.uncached_input.max(b.uncached_input),
            cached_input: a.cached_input.max(b.cached_input),
            cache_creation: a.cache_creation.max(b.cache_creation),
            output: a.output.max(b.output),
            reasoning: a.reasoning.max(b.reasoning),
        },
        cache_creation_1h: held.cache_creation_1h.max(copy.cache_creation_1h),
        reported_cost_usd,
        ..held.clone()
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct BucketKey {
    day: Day,
    hour_index: i64,
    provider: Provider,
    model: Arc<str>,
    source: Arc<str>,
}

struct Contribution {
    record: UsageRecord,
    /// None when the first copy fell outside the window.
    bucket: Option<usize>,
}

/// Deduplicates across the whole scan; Claude copies records into resumed and forked transcripts.
pub(crate) struct Aggregator<'a> {
    window: &'a Window,
    days: DayFormatter,
    pricer: Pricer<'a>,
    aliases: &'a HashMap<String, String>,
    filter: Option<&'a ModelFilter>,
    buckets: IndexMap<BucketKey, Bucket>,
    seen: IndexMap<Arc<str>, Contribution>,
    alias_models: HashMap<String, Arc<str>>,
}

impl<'a> Aggregator<'a> {
    pub(crate) fn new(
        window: &'a Window,
        rates: &'a RateTable,
        overrides: &'a RateTable,
        aliases: &'a HashMap<String, String>,
        filter: Option<&'a ModelFilter>,
    ) -> Self {
        Self {
            window,
            days: DayFormatter::new(&window.time_zone),
            pricer: Pricer::new(rates, overrides),
            aliases,
            filter,
            buckets: IndexMap::new(),
            seen: IndexMap::new(),
            alias_models: HashMap::new(),
        }
    }

    // Aliases price at the target's rate.
    fn map_model(&mut self, record: &UsageRecord) -> Option<UsageRecord> {
        let target = self.aliases.get(&*record.model)?;
        let model = self
            .alias_models
            .entry(target.clone())
            .or_insert_with(|| Arc::from(target.as_str()))
            .clone();
        Some(UsageRecord {
            model,
            ..record.clone()
        })
    }

    /// Whether the record counted in a bucket of the window.
    pub(crate) fn add(&mut self, input: &UsageRecord, source: &Arc<str>) -> bool {
        if self.filter.is_some_and(|filter| !filter.keeps(input)) {
            return false;
        }
        let mapped = self.map_model(input);
        let record = mapped.as_ref().unwrap_or(input);
        if let Some(key) = &record.dedupe_key {
            if let Some(held) = self.seen.get_mut(key) {
                if held.bucket.is_some() {
                    held.record = merge_usage_copies(&held.record, record);
                }
                return false;
            }
        }
        let bucket = self.place_in_window(record, source);
        if let Some(key) = &record.dedupe_key {
            self.seen.insert(
                key.clone(),
                Contribution {
                    record: record.clone(),
                    bucket,
                },
            );
        }
        let Some(bucket) = bucket else {
            return false;
        };
        let (_, slot) = self
            .buckets
            .get_index_mut(bucket)
            .expect("placed bucket exists");
        // Keyed usage is counted in finish(), once all its copies are merged.
        if record.dedupe_key.is_none() {
            slot.accumulate(record, &mut self.pricer);
        }
        if !record.session_id.is_empty() {
            slot.sessions.insert(record.session_id.clone());
        }
        true
    }

    fn place_in_window(&mut self, record: &UsageRecord, source: &Arc<str>) -> Option<usize> {
        let hourly = self.window.hourly;
        if let Some((since, until)) = hourly {
            if record.timestamp_ms < since || record.timestamp_ms >= until {
                return None;
            }
        }
        let day = self.days.day(record.timestamp_ms)?;
        if hourly.is_none() && (day < self.window.since_day || day > self.window.until_day) {
            return None;
        }
        let hour_index = hourly.map_or(-1, |(since, _)| (record.timestamp_ms - since) / HOUR_MS);
        let entry = self.buckets.entry(BucketKey {
            day,
            hour_index,
            provider: record.provider,
            model: record.model.clone(),
            source: source.clone(),
        });
        let index = entry.index();
        entry.or_default();
        Some(index)
    }

    pub(crate) fn finish(mut self) -> Vec<Value> {
        for contribution in std::mem::take(&mut self.seen).into_values() {
            if let Some(index) = contribution.bucket {
                let (_, bucket) = self.buckets.get_index_mut(index).expect("bucket exists");
                bucket.accumulate(&contribution.record, &mut self.pricer);
            }
        }
        let collator = icu_collator::Collator::try_new(Default::default(), Default::default())
            .expect("compiled default collation data");
        let mut rows: Vec<(BucketKey, Bucket)> = self.buckets.into_iter().collect();
        rows.sort_by(|(a, _), (b, _)| {
            a.day
                .cmp(&b.day)
                .then(a.hour_index.cmp(&b.hour_index))
                .then(a.provider.as_str().cmp(b.provider.as_str()))
                .then_with(|| collator.compare(&a.model, &b.model))
        });
        let hourly_since = self.window.hourly.map(|(since, _)| since);
        rows.into_iter()
            .map(|(key, bucket)| bucket_json(&key, &bucket, hourly_since))
            .collect()
    }
}

fn round_usd(value: f64) -> f64 {
    (value * 1e6).round() / 1e6
}

fn bucket_json(key: &BucketKey, bucket: &Bucket, hourly_since: Option<i64>) -> Value {
    let mut out = Map::new();
    out.insert("day".into(), json!(format_day(key.day)));
    if let Some(since) = hourly_since {
        out.insert(
            "hourStart".into(),
            json!(crate::auth_service::iso(since + key.hour_index * HOUR_MS)),
        );
    }
    out.insert("provider".into(), json!(key.provider.as_str()));
    out.insert("model".into(), json!(&*key.model));
    if !key.source.is_empty() {
        out.insert("sourcePath".into(), json!(&*key.source));
    }
    out.insert("totals".into(), bucket.totals.to_json());
    out.insert("costUsd".into(), json!(bucket.cost_usd));
    out.insert("cacheSavingsUsd".into(), json!(bucket.cache_savings_usd));
    if let Some(category) = bucket.category_cost_usd {
        out.insert(
            "categoryCostUsd".into(),
            json!({
                "input": round_usd(category.input),
                "cacheRead": round_usd(category.cache_read),
                "cacheWrite": round_usd(category.cache_write),
                "output": round_usd(category.output),
            }),
        );
    }
    for (name, value) in [
        ("fastCostUsd", bucket.fast_cost_usd),
        ("ultrafastCostUsd", bucket.ultrafast_cost_usd),
        ("speedPremiumUsd", bucket.speed_premium_usd),
    ] {
        let rounded = round_usd(value);
        if rounded != 0.0 {
            out.insert(name.into(), json!(rounded));
        }
    }
    out.insert("costSource".into(), json!(bucket.cost_source().as_str()));
    out.insert("records".into(), json!(bucket.records));
    out.insert("unpricedRecords".into(), json!(bucket.unpriced_records));
    out.insert("unpricedTokens".into(), json!(bucket.unpriced_tokens));
    out.insert("sessions".into(), json!(bucket.sessions.len()));
    Value::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage::pricing::{ModelRate, SpeedRates, TokenRates};
    use crate::usage::record::parse_iso_ms;

    fn rates() -> RateTable {
        let mut table = RateTable::new();
        table.insert(
            "claude-fable-5".into(),
            Arc::new(ModelRate {
                speeds: SpeedRates {
                    standard: TokenRates {
                        input: 1e-5,
                        output: 5e-5,
                        cache_read: 1e-6,
                        cache_creation: 1.25e-5,
                        cache_creation_1h: 2e-5,
                    },
                    fast: Some(TokenRates {
                        input: 2e-5,
                        output: 1e-4,
                        cache_read: 2e-6,
                        cache_creation: 2.5e-5,
                        cache_creation_1h: 4e-5,
                    }),
                    ultrafast: None,
                },
                context_tiers: Vec::new(),
            }),
        );
        table
    }

    fn record() -> UsageRecord {
        UsageRecord {
            provider: Provider::Claude,
            timestamp_ms: parse_iso_ms("2026-08-07T04:05:13.944Z").unwrap(),
            model: "claude-fable-5".into(),
            session_id: "session-a".into(),
            totals: Totals {
                uncached_input: 100,
                cached_input: 1000,
                cache_creation: 10,
                output: 50,
                reasoning: 0,
            },
            cache_creation_1h: 0,
            reported_cost_usd: None,
            speed: Speed::Standard,
            dedupe_key: None,
        }
    }

    fn window(time_zone: &str, hourly: bool) -> Window {
        Window {
            time_zone: time_zone.into(),
            since_day: parse_day("2026-08-01").unwrap(),
            until_day: parse_day("2026-08-31").unwrap(),
            hourly: hourly.then(|| {
                (
                    parse_iso_ms("2026-08-06T04:37:00.000Z").unwrap(),
                    parse_iso_ms("2026-08-07T04:37:00.000Z").unwrap(),
                )
            }),
        }
    }

    fn aggregate(records: &[UsageRecord], window: &Window) -> Vec<Value> {
        aggregate_with(records, window, &HashMap::new(), None)
    }

    fn aggregate_with(
        records: &[UsageRecord],
        window: &Window,
        aliases: &HashMap<String, String>,
        filter: Option<&ModelFilter>,
    ) -> Vec<Value> {
        let rates = rates();
        let overrides = RateTable::new();
        let mut aggregator = Aggregator::new(window, &rates, &overrides, aliases, filter);
        let source: Arc<str> = "".into();
        for record in records {
            aggregator.add(record, &source);
        }
        aggregator.finish()
    }

    fn close(value: &Value, expected: f64) -> bool {
        (value.as_f64().unwrap() - expected).abs() < 1e-12
    }

    #[test]
    fn splits_a_buckets_cost_by_category_and_speed() {
        let fast = UsageRecord {
            speed: Speed::Fast,
            ..record()
        };
        let buckets = aggregate(&[record(), fast], &window("UTC", false));
        let bucket = &buckets[0];
        // The reference asserts these with two-digit `closeTo`; these are the exact sums.
        assert!(close(&bucket["costUsd"], 0.013875));
        assert!(close(&bucket["categoryCostUsd"]["input"], 0.003));
        assert!(close(&bucket["categoryCostUsd"]["cacheRead"], 0.003));
        assert!(close(&bucket["categoryCostUsd"]["cacheWrite"], 0.000375));
        assert!(close(&bucket["categoryCostUsd"]["output"], 0.0075));
        assert!(close(&bucket["fastCostUsd"], 0.00925));
        assert!(close(&bucket["speedPremiumUsd"], 0.004625));
        assert!(bucket.get("ultrafastCostUsd").is_none());
    }

    #[test]
    fn merges_partial_copies_by_channel_maximum_in_the_first_copys_bucket() {
        let partial = UsageRecord {
            dedupe_key: Some("msg_1:".into()),
            speed: Speed::Fast,
            reported_cost_usd: Some(1.0),
            totals: Totals {
                cached_input: 1200,
                output: 3,
                reasoning: 5,
                ..record().totals
            },
            ..record()
        };
        let complete = UsageRecord {
            dedupe_key: Some("msg_1:".into()),
            model: "claude-fable-5[1m]".into(),
            timestamp_ms: parse_iso_ms("2026-08-08T12:00:00Z").unwrap(),
            session_id: "session-fork".into(),
            reported_cost_usd: Some(2.0),
            totals: Totals {
                uncached_input: 2,
                cached_input: 1000,
                cache_creation: 40,
                output: 264,
                reasoning: 135,
            },
            ..record()
        };
        let zero = UsageRecord {
            totals: Totals::default(),
            reported_cost_usd: None,
            ..partial.clone()
        };
        let window = window("UTC", false);
        for copies in [
            [&zero, &partial, &complete, &complete],
            [&complete, &partial, &zero, &zero],
        ] {
            let rates = rates();
            let overrides = RateTable::new();
            let aliases = HashMap::new();
            let mut aggregator = Aggregator::new(&window, &rates, &overrides, &aliases, None);
            for (index, copy) in copies.iter().enumerate() {
                aggregator.add(copy, &Arc::from(format!("{index}.jsonl")));
            }
            let merged = UsageRecord {
                reported_cost_usd: Some(2.0),
                totals: Totals {
                    uncached_input: 100,
                    cached_input: 1200,
                    ..complete.totals
                },
                ..copies[0].clone()
            };
            let mut expected = Aggregator::new(&window, &rates, &overrides, &aliases, None);
            expected.add(&merged, &Arc::from("0.jsonl"));
            assert_eq!(aggregator.finish(), expected.finish());
        }
    }

    #[test]
    fn buckets_by_the_day_in_the_requested_time_zone() {
        let utc = aggregate(&[record()], &window("UTC", false));
        let los_angeles = aggregate(&[record()], &window("America/Los_Angeles", false));
        assert_eq!(utc[0]["day"], "2026-08-07");
        assert_eq!(los_angeles[0]["day"], "2026-08-06");
    }

    #[test]
    fn places_records_across_a_dst_change_on_their_local_days() {
        // Los Angeles leaves daylight time at 2026-11-01 09:00Z (02:00 PDT becomes 01:00 PST).
        let at = |iso: &str| UsageRecord {
            timestamp_ms: parse_iso_ms(iso).unwrap(),
            ..record()
        };
        let window = Window {
            time_zone: "America/Los_Angeles".into(),
            since_day: parse_day("2026-10-31").unwrap(),
            until_day: parse_day("2026-11-02").unwrap(),
            hourly: None,
        };
        let buckets = aggregate(
            &[
                // 23:30 PDT on Oct 31.
                at("2026-11-01T06:30:00Z"),
                // 23:30 PST on Nov 1: a UTC-7 reading would put it on Nov 2.
                at("2026-11-02T07:30:00Z"),
                // 00:30 PST on Nov 2.
                at("2026-11-02T08:30:00Z"),
            ],
            &window,
        );
        let days: Vec<_> = buckets.iter().map(|b| b["day"].clone()).collect();
        assert_eq!(days, ["2026-10-31", "2026-11-01", "2026-11-02"]);
        let mut formatter = DayFormatter::new("Europe/Berlin");
        // 2026-03-29 01:00Z: Berlin skips 02:00-03:00 local; both sides stay on March 29.
        assert_eq!(
            formatter.day(parse_iso_ms("2026-03-29T00:30:00Z").unwrap()),
            parse_day("2026-03-29")
        );
        assert_eq!(
            formatter.day(parse_iso_ms("2026-03-28T22:59:59Z").unwrap()),
            parse_day("2026-03-28")
        );
    }

    #[test]
    fn splits_hourly_requests_into_buckets_anchored_to_the_window_start() {
        let at = |iso: &str| UsageRecord {
            timestamp_ms: parse_iso_ms(iso).unwrap(),
            ..record()
        };
        let buckets = aggregate(
            &[
                at("2026-08-07T02:40:13.944Z"),
                at("2026-08-07T03:40:13.944Z"),
            ],
            &window("America/Los_Angeles", true),
        );
        let cells: Vec<_> = buckets
            .iter()
            .map(|b| (b["day"].clone(), b["hourStart"].clone()))
            .collect();
        assert_eq!(
            cells,
            [
                (json!("2026-08-06"), json!("2026-08-07T02:37:00.000Z")),
                (json!("2026-08-06"), json!("2026-08-07T03:37:00.000Z")),
            ]
        );
    }

    #[test]
    fn counts_tokens_but_not_cost_for_a_model_with_no_rate() {
        let buckets = aggregate(
            &[UsageRecord {
                model: "kimi-k3".into(),
                ..record()
            }],
            &window("UTC", false),
        );
        assert_eq!(buckets[0]["costUsd"], 0.0);
        assert_eq!(buckets[0]["costSource"], "unpriced");
        assert_eq!(buckets[0]["unpricedRecords"], 1);
        assert_eq!(buckets[0]["unpricedTokens"], 1160);
        assert_eq!(buckets[0]["totals"]["outputTokens"], 50);
    }

    #[test]
    fn folds_an_aliased_model_into_its_target() {
        let aliases = resolve_model_aliases(&json!({"example-preview": "claude-fable-5"}));
        let buckets = aggregate_with(
            &[
                record(),
                UsageRecord {
                    model: "example-preview".into(),
                    ..record()
                },
            ],
            &window("UTC", false),
            &aliases,
            None,
        );
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0]["model"], "claude-fable-5");
        assert_eq!(buckets[0]["records"], 2);
        assert!(close(&buckets[0]["costUsd"], 0.00925));
    }

    #[test]
    fn resolves_alias_chains_and_drops_cycles() {
        let aliases = resolve_model_aliases(&json!({"a": "b", "b": "c", "x": "y", "y": "x"}));
        assert_eq!(aliases.get("a").map(String::as_str), Some("c"));
        assert_eq!(aliases.get("b").map(String::as_str), Some("c"));
        assert!(!aliases.contains_key("x") && !aliases.contains_key("y"));
    }

    #[test]
    fn filters_original_model_ids_before_aliases() {
        let at = |model: &str, session: &str, output: u64| UsageRecord {
            model: model.into(),
            session_id: session.into(),
            totals: Totals {
                output,
                ..record().totals
            },
            ..record()
        };
        let records = [
            at("orbit-1", "mixed", 3),
            at("orbit-2", "mixed", 5),
            at("drift-9", "mixed", 7),
            at("drift-9", "excluded-only", 11),
        ];
        let aliases = resolve_model_aliases(&json!({"drift-9": "orbit-1"}));
        let window = window("UTC", false);
        let cells = |filter: Option<&ModelFilter>| {
            aggregate_with(&records, &window, &aliases, filter)
                .iter()
                .map(|b| {
                    (
                        b["model"].as_str().unwrap().to_owned(),
                        b["totals"]["outputTokens"].as_u64().unwrap(),
                        b["sessions"].as_u64().unwrap(),
                    )
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            cells(None),
            [("orbit-1".into(), 21, 2), ("orbit-2".into(), 5, 1)]
        );
        let include = ModelFilter::canonical(Some(&json!({"include":[
            {"provider":"claude","model":"orbit-1"},{"model":"orbit-2"},
            {"provider":"codex","model":"drift-9"}]})))
        .unwrap();
        let kept = [("orbit-1".into(), 3, 1), ("orbit-2".into(), 5, 1)];
        assert_eq!(cells(Some(&include)), kept);
        let exclude =
            ModelFilter::canonical(Some(&json!({"exclude":[{"model":"drift-9"}]}))).unwrap();
        assert_eq!(cells(Some(&exclude)), kept);
        let nothing = ModelFilter::canonical(Some(&json!({"include":[]}))).unwrap();
        assert!(cells(Some(&nothing)).is_empty());
        assert_eq!(ModelFilter::canonical(Some(&json!({"exclude":[]}))), None);
        assert_eq!(
            include.to_json(),
            json!({"include":[
                {"provider":"claude","model":"orbit-1"},
                {"provider":"codex","model":"drift-9"},
                {"model":"orbit-2"}]})
        );
    }
}

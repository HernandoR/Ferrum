//! Model token rates from the LiteLLM price table, and the cost of a record
//! (`usage/usagePricing.ts`).
use super::record::{Speed, Totals, UsageRecord};
use indexmap::IndexMap;
use regex::Regex;
use serde_json::{Map, Value};
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct TokenRates {
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_creation: f64,
    /// Cache writes with a 1-hour TTL; the 5-minute rate when unpublished.
    pub cache_creation_1h: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SpeedRates {
    pub standard: TokenRates,
    pub fast: Option<TokenRates>,
    pub ultrafast: Option<TokenRates>,
}

/// A request whose prompt exceeds `threshold_tokens` bills every token at this tier.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ContextTier {
    pub threshold_tokens: u64,
    pub rate: SpeedRates,
}

/// Omits LiteLLM's flex and batch variants, which transcripts do not record.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ModelRate {
    pub speeds: SpeedRates,
    /// Sorted by descending threshold.
    pub context_tiers: Vec<ContextTier>,
}

pub(crate) type RateTable = IndexMap<String, Arc<ModelRate>>;

/// `usagePriceOverrides`: per-million prices a user set for a model ID.
pub(crate) fn override_rate_table(overrides: &Value) -> RateTable {
    let mut table = RateTable::new();
    for (model, prices) in overrides.as_object().into_iter().flatten() {
        let price = |key: &str| prices.get(key).and_then(Value::as_f64);
        let (Some(input), Some(output)) = (
            price("inputCostPerMillionTokens"),
            price("outputCostPerMillionTokens"),
        ) else {
            continue;
        };
        let cache_creation = price("cacheWriteCostPerMillionTokens").unwrap_or(input) / 1e6;
        let standard = TokenRates {
            input: input / 1e6,
            output: output / 1e6,
            cache_read: price("cacheReadCostPerMillionTokens").unwrap_or(input) / 1e6,
            cache_creation,
            cache_creation_1h: cache_creation,
        };
        table.insert(
            model.trim().to_owned(),
            Arc::new(ModelRate {
                speeds: SpeedRates {
                    standard,
                    fast: None,
                    ultrafast: None,
                },
                context_tiers: Vec::new(),
            }),
        );
    }
    table
}

fn finite(value: Option<&Value>) -> Option<f64> {
    value.and_then(Value::as_f64).filter(|n| n.is_finite())
}

// Missing cache rates fall back to input pricing, and a missing 1-hour write rate to the 5-minute one.
fn read_token_rates(
    entry: &Map<String, Value>,
    suffix: &str,
    standard: Option<&TokenRates>,
    output_fallback: Option<f64>,
) -> Option<TokenRates> {
    let input = finite(entry.get(&format!("input_cost_per_token{suffix}")))?;
    let output =
        finite(entry.get(&format!("output_cost_per_token{suffix}"))).or(output_fallback)?;
    let cache_rate = |name: &str, field: fn(&TokenRates) -> f64, fallback: f64| {
        finite(entry.get(&format!("{name}{suffix}"))).unwrap_or_else(|| match standard {
            Some(standard) if standard.input > 0.0 => field(standard) / standard.input * input,
            _ => fallback,
        })
    };
    let cache_creation = cache_rate(
        "cache_creation_input_token_cost",
        |r| r.cache_creation,
        input,
    );
    Some(TokenRates {
        input,
        output,
        cache_read: cache_rate("cache_read_input_token_cost", |r| r.cache_read, input),
        cache_creation,
        cache_creation_1h: cache_rate(
            "cache_creation_input_token_cost_above_1hr",
            |r| r.cache_creation_1h,
            cache_creation,
        ),
    })
}

fn scale(rates: &TokenRates, multiple: f64) -> TokenRates {
    TokenRates {
        input: rates.input * multiple,
        output: rates.output * multiple,
        cache_read: rates.cache_read * multiple,
        cache_creation: rates.cache_creation * multiple,
        cache_creation_1h: rates.cache_creation_1h * multiple,
    }
}

fn fast_multiplier(entry: &Map<String, Value>) -> Option<f64> {
    let specific = entry.get("provider_specific_entry")?.as_object()?;
    finite(specific.get("fast")).filter(|&fast| fast > 0.0)
}

fn read_speed_rates(entry: &Map<String, Value>, standard: TokenRates, suffix: &str) -> SpeedRates {
    let fast = match fast_multiplier(entry) {
        Some(multiple) => Some(scale(&standard, multiple)),
        None => read_token_rates(entry, &format!("{suffix}_priority"), Some(&standard), None),
    };
    let ultrafast = read_token_rates(entry, &format!("{suffix}_ultrafast"), Some(&standard), None);
    SpeedRates {
        standard,
        fast,
        ultrafast,
    }
}

static CONTEXT_TIER_INPUT_KEY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^input_cost_per_token_above_(\d{1,7})k_tokens(?:_priority|_ultrafast)?$").unwrap()
});

// Fields a tier omits fall back to base rates, so a priority-only tier still prices standard requests at base.
fn read_context_tiers(entry: &Map<String, Value>, base: &TokenRates) -> Vec<ContextTier> {
    let mut thresholds: Vec<&str> = Vec::new();
    for key in entry.keys() {
        if let Some(found) = CONTEXT_TIER_INPUT_KEY.captures(key) {
            let threshold = found.get(1).map_or("", |m| m.as_str());
            if !thresholds.contains(&threshold) {
                thresholds.push(threshold);
            }
        }
    }
    let mut tiers: Vec<ContextTier> = thresholds
        .into_iter()
        .map(|threshold| {
            let suffix = format!("_above_{threshold}k_tokens");
            let standard =
                read_token_rates(entry, &suffix, Some(base), Some(base.output)).unwrap_or(*base);
            ContextTier {
                threshold_tokens: threshold.parse::<u64>().unwrap_or(0) * 1000,
                rate: read_speed_rates(entry, standard, &suffix),
            }
        })
        .collect();
    tiers.sort_by_key(|tier| std::cmp::Reverse(tier.threshold_tokens));
    tiers
}

// LiteLLM prefixes for the model makers' own APIs; their price beats a cloud's or reseller's for a bare name.
const FIRST_PARTY_PROVIDERS: &[&str] = &[
    "anthropic",
    "deepseek",
    "gemini",
    "meta",
    "mistral",
    "openai",
    "xai",
];

fn normalize_rate_key(model: &str) -> String {
    model.trim().to_lowercase()
}

fn bare_model_name(key: &str) -> &str {
    key.rsplit_once('/').map_or(key, |(_, bare)| bare)
}

// Only Bedrock's base ID gives a bare alias; its regional and GovCloud IDs carry markups.
fn bedrock_base_model_name(key: &str) -> &str {
    key.strip_prefix("anthropic.").unwrap_or(key)
}

// Price Claude's bracketed context variants at the base tier, the only name the rate table knows.
fn strip_variant_suffix(key: &str) -> &str {
    key.split_once('[').map_or(key, |(base, _)| base)
}

/// Drops models missing input or output rates, so cost is never understated.
pub(crate) fn parse_rate_table(document: &Value) -> RateTable {
    let mut table = RateTable::new();
    let Some(document) = document.as_object() else {
        return table;
    };
    for (name, raw) in document {
        let Some(entry) = raw.as_object() else {
            continue;
        };
        let Some(standard) = read_token_rates(entry, "", None, None) else {
            continue;
        };
        let key = normalize_rate_key(name);
        if key.is_empty() {
            continue;
        }
        table.insert(
            key,
            Arc::new(ModelRate {
                speeds: read_speed_rates(entry, standard, ""),
                context_tiers: read_context_tiers(entry, &standard),
            }),
        );
    }

    let mut candidates: IndexMap<String, (Option<ModelRate>, bool)> = IndexMap::new();
    for (key, rate) in &table {
        let slash = key.find('/');
        let alias = match slash {
            None => bedrock_base_model_name(key),
            Some(_) => bare_model_name(key),
        };
        if alias.is_empty() || alias == key || table.contains_key(alias) {
            continue;
        }
        let first_party = slash.is_some_and(|at| FIRST_PARTY_PROVIDERS.contains(&&key[..at]));
        match candidates.get_mut(alias) {
            Some(held) if !first_party || held.1 => {
                if let Some(held_rate) = held.0.as_ref().filter(|_| first_party == held.1) {
                    held.0 = merge_alias_rate(held_rate, rate);
                }
            }
            _ => {
                candidates.insert(alias.to_owned(), (Some((**rate).clone()), first_party));
            }
        }
    }
    for (alias, (rate, _)) in candidates {
        if let Some(rate) = rate {
            table.insert(alias, Arc::new(rate));
        }
    }
    table
}

// Resellers often omit speed and context tiers, so a missing tier fills from the other entry instead of conflicting.
fn merge_speed_rates(a: &SpeedRates, b: &SpeedRates) -> Option<SpeedRates> {
    let fast = a.fast.or(b.fast);
    let ultrafast = a.ultrafast.or(b.ultrafast);
    (a.standard == b.standard && fast == b.fast.or(fast) && ultrafast == b.ultrafast.or(ultrafast))
        .then_some(SpeedRates {
            standard: a.standard,
            fast,
            ultrafast,
        })
}

fn merge_context_tiers(a: &[ContextTier], b: &[ContextTier]) -> Option<Vec<ContextTier>> {
    if a.is_empty() {
        return Some(b.to_vec());
    }
    if b.is_empty() {
        return Some(a.to_vec());
    }
    if a.len() != b.len() {
        return None;
    }
    a.iter()
        .zip(b)
        .map(|(tier, other)| {
            let rate = merge_speed_rates(&tier.rate, &other.rate)?;
            (tier.threshold_tokens == other.threshold_tokens).then_some(ContextTier {
                threshold_tokens: tier.threshold_tokens,
                rate,
            })
        })
        .collect()
}

fn merge_alias_rate(a: &ModelRate, b: &ModelRate) -> Option<ModelRate> {
    Some(ModelRate {
        speeds: merge_speed_rates(&a.speeds, &b.speeds)?,
        context_tiers: merge_context_tiers(&a.context_tiers, &b.context_tiers)?,
    })
}

// Synthetic messages are unbilled; bare family names are generation-ambiguous and remain unpriced.
const UNPRICEABLE_MODELS: &[&str] = &[
    "<synthetic>",
    "synthetic",
    "opus",
    "sonnet",
    "haiku",
    "fable",
];

pub(crate) fn lookup_rate(table: &RateTable, model: &str) -> Option<Arc<ModelRate>> {
    let key = normalize_rate_key(model);
    let key = strip_variant_suffix(&key);
    let bare = bare_model_name(key);
    if bare.is_empty() || UNPRICEABLE_MODELS.contains(&bare) {
        return None;
    }
    table.get(key).cloned()
}

/// A priceable model the table has no rate for; a newer table may list it.
pub(crate) fn is_unlisted_model(table: &RateTable, model: &str) -> bool {
    let key = normalize_rate_key(model);
    let bare = bare_model_name(strip_variant_suffix(&key));
    !bare.is_empty() && !UNPRICEABLE_MODELS.contains(&bare) && lookup_rate(table, model).is_none()
}

// A tier without the requested speed keeps the base tier's rate for that speed.
fn rates_at(rate: &ModelRate, speed: Speed, totals: &Totals) -> TokenRates {
    let prompt = totals.prompt();
    let tier = rate
        .context_tiers
        .iter()
        .find(|tier| prompt > tier.threshold_tokens)
        .map(|tier| &tier.rate);
    let pick = |rates: &SpeedRates| match speed {
        Speed::Standard => None,
        Speed::Fast => rates.fast,
        Speed::Ultrafast => rates.ultrafast,
    };
    if speed == Speed::Standard {
        return tier.unwrap_or(&rate.speeds).standard;
    }
    tier.and_then(pick)
        .or_else(|| pick(&rate.speeds))
        .unwrap_or_else(|| tier.unwrap_or(&rate.speeds).standard)
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct CategoryCost {
    pub input: f64,
    pub cache_read: f64,
    pub cache_write: f64,
    pub output: f64,
}

impl CategoryCost {
    fn sum(&self) -> f64 {
        self.input + self.cache_read + self.cache_write + self.output
    }

    fn scaled(&self, factor: f64) -> Self {
        Self {
            input: self.input * factor,
            cache_read: self.cache_read * factor,
            cache_write: self.cache_write * factor,
            output: self.output * factor,
        }
    }

    pub(crate) fn add(&mut self, other: &Self) {
        self.input += other.input;
        self.cache_read += other.cache_read;
        self.cache_write += other.cache_write;
        self.output += other.output;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CostSource {
    ProviderReported,
    ModelPriced,
    Unpriced,
}

impl CostSource {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ProviderReported => "providerReported",
            Self::ModelPriced => "modelPriced",
            Self::Unpriced => "unpriced",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct PricedUsage {
    pub cost_usd: f64,
    pub cost_source: CostSource,
    pub category_cost_usd: Option<CategoryCost>,
    pub speed_premium_usd: f64,
    pub cache_savings_usd: f64,
}

fn cost_by_category(record: &UsageRecord, rates: &TokenRates) -> CategoryCost {
    let totals = &record.totals;
    let one_hour = record.cache_creation_1h.min(totals.cache_creation);
    CategoryCost {
        input: totals.uncached_input as f64 * rates.input,
        cache_read: totals.cached_input as f64 * rates.cache_read,
        cache_write: (totals.cache_creation - one_hour) as f64 * rates.cache_creation
            + one_hour as f64 * rates.cache_creation_1h,
        output: totals.output as f64 * rates.output,
    }
}

/// Resolves each model's rate once per pricing pass.
pub(crate) struct Pricer<'a> {
    rates: &'a RateTable,
    overrides: &'a RateTable,
    resolved: HashMap<Arc<str>, Option<Arc<ModelRate>>>,
}

impl<'a> Pricer<'a> {
    pub(crate) fn new(rates: &'a RateTable, overrides: &'a RateTable) -> Self {
        Self {
            rates,
            overrides,
            resolved: HashMap::new(),
        }
    }

    /// `priceUsageWithCacheSavings`. Reasoning tokens are already in output and are not charged twice.
    pub(crate) fn price(&mut self, record: &UsageRecord) -> PricedUsage {
        let override_rate = self.overrides.get(record.model.trim()).cloned();
        let reported = record
            .reported_cost_usd
            .filter(|cost| override_rate.is_none() && cost.is_finite());
        let unsplit = |cost_usd, cost_source, cache_savings_usd| PricedUsage {
            cost_usd,
            cost_source,
            category_cost_usd: None,
            speed_premium_usd: 0.0,
            cache_savings_usd,
        };
        let rate = match override_rate {
            Some(rate) => Some(rate),
            None => {
                let model = if record.provider == super::record::Provider::Copilot {
                    super::copilot::rate_model(&record.model)
                } else {
                    record.model.clone()
                };
                self.resolved
                    .entry(model.clone())
                    .or_insert_with(|| lookup_rate(self.rates, &model))
                    .clone()
            }
        };
        let Some(rate) = rate else {
            return match reported {
                Some(cost) => unsplit(cost, CostSource::ProviderReported, 0.0),
                None => unsplit(0.0, CostSource::Unpriced, 0.0),
            };
        };
        let effective = rates_at(&rate, record.speed, &record.totals);
        let savings = record.totals.cached_input as f64 * (effective.input - effective.cache_read);
        let list = cost_by_category(record, &effective);
        let list_usd = list.sum();
        if let Some(cost) = reported.filter(|_| list_usd <= 0.0) {
            return unsplit(cost, CostSource::ProviderReported, savings);
        }
        let premium = if record.speed == Speed::Standard {
            0.0
        } else {
            list_usd
                - cost_by_category(record, &rates_at(&rate, Speed::Standard, &record.totals)).sum()
        };
        let factor = reported.map_or(1.0, |cost| cost / list_usd);
        PricedUsage {
            cost_usd: reported.unwrap_or(list_usd),
            cost_source: if reported.is_some() {
                CostSource::ProviderReported
            } else {
                CostSource::ModelPriced
            },
            category_cost_usd: Some(list.scaled(factor)),
            speed_premium_usd: premium * factor,
            cache_savings_usd: savings,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage::record::Provider;
    use serde_json::json;

    fn rate(input: f64, cache_read: Option<f64>) -> Value {
        let mut entry =
            json!({"input_cost_per_token": input, "output_cost_per_token": input * 5.0});
        if let Some(cache_read) = cache_read {
            entry["cache_read_input_token_cost"] = json!(cache_read);
        }
        entry
    }

    fn record(model: &str, reported: Option<f64>, speed: Speed) -> UsageRecord {
        UsageRecord {
            provider: Provider::Claude,
            timestamp_ms: 0,
            model: model.into(),
            session_id: "".into(),
            totals: Totals {
                uncached_input: 1_000_000,
                cached_input: 1_000_000,
                cache_creation: 1_000_000,
                output: 1_000_000,
                reasoning: 500_000,
            },
            cache_creation_1h: 0,
            reported_cost_usd: reported,
            speed,
            dedupe_key: None,
        }
    }

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9 * b.abs().max(1.0)
    }

    #[test]
    fn custom_rates_win_over_public_and_reported_costs() {
        let table = parse_rate_table(&json!({"example-model": rate(1.0, None)}));
        let overrides = override_rate_table(&json!({"example-model": {
            "inputCostPerMillionTokens": 2, "outputCostPerMillionTokens": 8,
            "cacheReadCostPerMillionTokens": 0.5, "cacheWriteCostPerMillionTokens": 3}}));
        for reported in [None, Some(99.0)] {
            let priced = Pricer::new(&table, &overrides).price(&record(
                "example-model",
                reported,
                Speed::Standard,
            ));
            assert!(close(priced.cost_usd, 13.5));
            assert_eq!(priced.cost_source, CostSource::ModelPriced);
            assert!(close(priced.cache_savings_usd, 1.5));
        }
    }

    #[test]
    fn splits_cost_by_category_and_prices_the_speed_premium() {
        let mut entry = rate(4e-6, Some(4e-7));
        entry["cache_creation_input_token_cost"] = json!(5e-6);
        entry["provider_specific_entry"] = json!({"fast": 2});
        let table = parse_rate_table(&json!({"claude-opus-5-5": entry}));
        let empty = RateTable::new();
        let mut pricer = Pricer::new(&table, &empty);

        let fast = pricer.price(&record("claude-opus-5-5", None, Speed::Fast));
        assert!(close(fast.cost_usd, 58.8));
        let split = fast.category_cost_usd.unwrap();
        assert!(close(split.input, 8.0) && close(split.cache_read, 0.8));
        assert!(close(split.cache_write, 10.0) && close(split.output, 40.0));
        assert!(close(fast.speed_premium_usd, 29.4));

        let reported = pricer.price(&record("claude-opus-5-5", Some(29.4), Speed::Fast));
        assert_eq!(reported.cost_usd, 29.4);
        assert_eq!(reported.cost_source, CostSource::ProviderReported);
        assert!(close(reported.category_cost_usd.unwrap().output, 20.0));
        assert!(close(reported.speed_premium_usd, 14.7));

        let unknown = pricer.price(&record("unknown-model", Some(29.4), Speed::Fast));
        assert_eq!(unknown.cost_usd, 29.4);
        assert_eq!(unknown.category_cost_usd, None);
        assert_eq!(unknown.speed_premium_usd, 0.0);
    }

    #[test]
    fn prices_priority_and_ultrafast_at_their_published_rates() {
        let mut astra = rate(1e-5, Some(1e-6));
        for (key, value) in [
            ("input_cost_per_token_priority", 2e-5),
            ("output_cost_per_token_priority", 1e-4),
            ("cache_read_input_token_cost_priority", 2e-6),
            ("input_cost_per_token_ultrafast", 6e-5),
            ("output_cost_per_token_ultrafast", 3e-4),
        ] {
            astra[key] = json!(value);
        }
        let table =
            parse_rate_table(&json!({"gpt-6-astra": astra, "gpt-6-sol": rate(2e-6, Some(2e-7))}));
        let empty = RateTable::new();
        let mut pricer = Pricer::new(&table, &empty);
        let mut cost = |model: &str, speed: Speed| pricer.price(&record(model, None, speed));
        let standard = cost("gpt-6-astra", Speed::Standard);
        assert!(close(
            cost("gpt-6-astra", Speed::Fast).cost_usd,
            2.0 * standard.cost_usd
        ));
        let ultrafast = cost("gpt-6-astra", Speed::Ultrafast);
        assert!(close(ultrafast.cost_usd, 6.0 * standard.cost_usd));
        assert!(close(
            ultrafast.cache_savings_usd,
            6.0 * standard.cache_savings_usd
        ));
        assert_eq!(
            cost("gpt-6-sol", Speed::Ultrafast).cost_usd,
            cost("gpt-6-sol", Speed::Standard).cost_usd
        );
    }

    #[test]
    fn prices_a_long_prompt_at_its_context_tier() {
        let table = parse_rate_table(&json!({
            "claude-haiku-5-5": {
                "input_cost_per_token": 1e-6, "output_cost_per_token": 5e-6,
                "cache_read_input_token_cost": 1e-7, "cache_creation_input_token_cost": 1.25e-6,
                "input_cost_per_token_above_100k_tokens": 2e-6,
                "output_cost_per_token_above_100k_tokens": 7.5e-6,
                "cache_read_input_token_cost_above_100k_tokens": 2e-7,
                "cache_creation_input_token_cost_above_100k_tokens": 2.5e-6
            },
            "gpt-6-sol": {
                "input_cost_per_token": 2e-6, "output_cost_per_token": 1e-5,
                "cache_read_input_token_cost": 2e-7,
                "input_cost_per_token_priority": 4e-6, "output_cost_per_token_priority": 2e-5,
                "cache_read_input_token_cost_priority": 4e-7,
                "input_cost_per_token_above_272k_tokens_priority": 8e-6,
                "output_cost_per_token_above_272k_tokens_priority": 3e-5,
                "cache_read_input_token_cost_above_272k_tokens_priority": 8e-7
            }
        }));
        let empty = RateTable::new();
        let mut pricer = Pricer::new(&table, &empty);
        let request = |model: &str, speed, totals: [u64; 4]| UsageRecord {
            totals: Totals {
                uncached_input: totals[0],
                cached_input: totals[1],
                cache_creation: totals[2],
                output: totals[3],
                reasoning: 0,
            },
            ..record(model, None, speed)
        };
        let haiku = pricer.price(&request(
            "claude-haiku-5-5",
            Speed::Standard,
            [10_000, 100_000, 10_000, 1_000],
        ));
        assert!(close(
            haiku.cost_usd,
            10_000.0 * 2e-6 + 100_000.0 * 2e-7 + 10_000.0 * 2.5e-6 + 1_000.0 * 7.5e-6
        ));
        let sol = pricer.price(&request(
            "gpt-6-sol",
            Speed::Fast,
            [20_000, 280_000, 0, 1_000],
        ));
        assert!(close(
            sol.cost_usd,
            20_000.0 * 8e-6 + 280_000.0 * 8e-7 + 1_000.0 * 3e-5
        ));
    }

    #[test]
    fn resolves_variant_and_bare_names() {
        let table = parse_rate_table(&json!({"claude-fable-5-1": rate(1e-5, Some(2.5e-7))}));
        assert_eq!(
            lookup_rate(&table, "claude-fable-5-1[1m]"),
            lookup_rate(&table, "claude-fable-5-1")
        );
        assert_eq!(lookup_rate(&table, "anthropic/Claude-Fable-5-1[1m]"), None);
        assert_eq!(lookup_rate(&table, "opus"), None);
        assert!(!is_unlisted_model(&table, "opus"));
        assert!(is_unlisted_model(&table, "claude-next"));

        let same = parse_rate_table(&json!({
            "provider-a/example-model": rate(1.0, None),
            "provider-b/example-model": rate(1.0, None),
        }));
        assert_eq!(
            lookup_rate(&same, "example-model"),
            lookup_rate(&same, "provider-a/example-model")
        );

        let reseller = ("kyma/gemini-4-argon", rate(5.4e-6, None));
        let makers = [
            ("gemini/gemini-4-argon", rate(2e-6, Some(1e-7))),
            ("vertex_ai/gemini-4-argon", rate(2e-6, Some(1e-7))),
        ];
        for reseller_first in [true, false] {
            let mut document = Map::new();
            if reseller_first {
                document.insert(reseller.0.into(), reseller.1.clone());
            }
            for (name, entry) in &makers {
                document.insert((*name).into(), entry.clone());
            }
            if !reseller_first {
                document.insert(reseller.0.into(), reseller.1.clone());
            }
            let table = parse_rate_table(&Value::Object(document));
            assert_eq!(
                lookup_rate(&table, "gemini-4-argon"),
                lookup_rate(&table, "gemini/gemini-4-argon")
            );
        }
    }
}

//! `server.getUsageSummary` and `server.refreshUsageRates`: token usage and
//! cost from Claude Code, Codex and GitHub Copilot transcripts on this machine
//! (`apps/server/src/usage/UsageService.ts`).
//!
//! Transcripts are parsed once and kept in memory by path, size and mtime; a
//! grown file resumes after the last line it parsed. Other providers'
//! directories are listed but not read. Only provider instances whose
//! `usageAccess` is `allowed` are read or listed; an instance not yet asked is
//! returned as an access request.
mod aggregate;
mod claude;
mod codex;
mod copilot;
mod pricing;
mod project;
mod rates;
mod reader;
mod record;
mod scan;
pub(crate) mod wrapped;

use aggregate::{format_day, parse_day, resolve_model_aliases, ModelFilter, Window};
use record::{days_from_civil, parse_iso_ms, Provider};
use scan::{FileCache, Source};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
};

const USAGE_CONTRACT_VERSION: u32 = 6;
// The slack includes writes just before local midnight on the window's first day.
const MTIME_SLACK_MS: i64 = 36 * 60 * 60 * 1000;
const MAX_HOURLY_WINDOW_MS: i64 = 24 * 60 * 60 * 1000;
const DAY_MS: i64 = 24 * 60 * 60 * 1000;

struct UsageService {
    files: Mutex<FileCache>,
    rates: rates::Rates,
    /// One scan at a time, so concurrent requests share a cold parse instead of repeating it.
    scan_lock: tokio::sync::Mutex<()>,
}

impl UsageService {
    fn global() -> &'static Self {
        static GLOBAL: OnceLock<UsageService> = OnceLock::new();
        GLOBAL.get_or_init(|| Self {
            files: Mutex::new(FileCache::new()),
            rates: rates::Rates::new(),
            scan_lock: tokio::sync::Mutex::new(()),
        })
    }
}

/// `UsageReadError`, as the RPC failure's error.
fn read_error(reason: &str, detail: String) -> Value {
    json!({"_tag":"UsageReadError","reason":reason,"detail":detail})
}

struct Input {
    since_day: String,
    until_day: String,
    time_zone: String,
    window: Window,
    window_start_ms: i64,
    filter: Option<ModelFilter>,
}

impl Input {
    fn parse(params: &Value) -> Result<Self, Value> {
        let text = |key: &str| params[key].as_str().unwrap_or_default().trim().to_owned();
        let (since_text, until_text) = (text("sinceDay"), text("untilDay"));
        let time_zone = text("timeZone");
        let invalid = |detail: String| read_error("invalidWindow", detail);
        if since_text > until_text {
            return Err(invalid(format!(
                "sinceDay '{since_text}' is after untilDay '{until_text}'"
            )));
        }
        let mut hourly = None;
        if params["resolution"] == "hour" {
            let instant = |key: &str| params[key].as_str().and_then(|t| parse_iso_ms(t.trim()));
            let (Some(since), Some(until)) = (instant("sinceTime"), instant("untilTime")) else {
                return Err(invalid(
                    "Hourly usage requires valid sinceTime and untilTime instants".into(),
                ));
            };
            if until - since <= 0 || until - since > MAX_HOURLY_WINDOW_MS {
                return Err(invalid(
                    "Hourly usage window must be greater than zero and at most 24 hours".into(),
                ));
            }
            hourly = Some((since, until));
        }
        let not_a_date = || invalid(format!("sinceDay '{since_text}' is not a valid date"));
        let since_day = parse_day(&since_text).ok_or_else(not_a_date)?;
        let (month, day) = (since_day / 100 % 100, since_day % 100);
        if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
            return Err(not_a_date());
        }
        let until_day = parse_day(&until_text)
            .ok_or_else(|| invalid(format!("untilDay '{until_text}' is not a valid date")))?;
        let since_midnight_ms = days_from_civil(
            i64::from(since_day / 10_000),
            i64::from(month),
            i64::from(day),
        ) * DAY_MS;
        Ok(Self {
            window_start_ms: hourly.map_or(since_midnight_ms, |(since, _)| since) - MTIME_SLACK_MS,
            window: Window {
                time_zone: time_zone.clone(),
                since_day,
                until_day,
                hourly,
            },
            since_day: format_day(since_day),
            until_day: format_day(until_day),
            time_zone,
            filter: ModelFilter::canonical(params.get("modelFilter")),
        })
    }
}

fn home_dir() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_default()
}

fn absolute(path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        std::env::current_dir().unwrap_or_default().join(path)
    }
}

/// `expandHomePath`: a leading `~` is the home directory.
fn expand_home(path: &str, home: &Path) -> PathBuf {
    match path.strip_prefix('~') {
        Some("") => home.to_path_buf(),
        Some(rest) if rest.starts_with('/') || rest.starts_with('\\') => home.join(&rest[1..]),
        _ => PathBuf::from(path),
    }
}

/// The provider drivers the summary covers, with the provider name their sources report.
const DRIVERS: [(&str, &str); 8] = [
    ("claudeAgent", "claude"),
    ("codex", "codex"),
    ("pi", "pi"),
    ("opencode", "opencode"),
    ("muse", "muse"),
    ("antigravity", "antigravity"),
    ("cursor", "cursor"),
    ("githubCopilot", "githubCopilot"),
];

/// The enabled instances of `driver`, its default instance included unless settings configure
/// one under the driver's own id. Claude and Codex instances are enabled unless turned off;
/// other drivers' only when turned on.
fn enabled_instances(settings: &Value, driver: &str) -> Vec<(String, Value)> {
    let mut entries: Vec<(String, Value)> = settings["providerInstances"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(_, instance)| instance["driver"] == driver)
        .map(|(id, instance)| (id.clone(), instance.clone()))
        .collect();
    if !entries.iter().any(|(id, _)| id == driver) {
        entries.push((driver.to_owned(), json!({"driver": driver})));
    }
    let default_enabled = matches!(driver, "codex" | "claudeAgent");
    entries.retain(|(_, instance)| {
        instance["enabled"].as_bool().unwrap_or(default_enabled)
            && instance["config"]["enabled"] != false
    });
    entries
}

/// The provider's transcript folder under the configured, instance, or default home.
fn transcript_dir(provider: Provider, instance: &Value, home: &Path) -> PathBuf {
    let (variable, folder, leaf) = match provider {
        Provider::Claude => ("CLAUDE_CONFIG_DIR", ".claude", "projects"),
        Provider::Codex => ("CODEX_HOME", ".codex", "sessions"),
        Provider::Copilot => ("COPILOT_HOME", ".copilot", "session-state"),
    };
    let config = &instance["config"];
    let configured = config["homePath"]
        .as_str()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(|path| expand_home(path, home));
    let from_environment = || {
        if provider == Provider::Codex && config["setupMode"] == "managed" {
            return None;
        }
        let own = instance["environment"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|entry| entry["name"].as_str() == Some(variable))
            .and_then(|entry| entry["value"].as_str().map(str::to_owned));
        own.or_else(|| std::env::var(variable).ok())
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .map(|value| expand_home(&value, home))
    };
    let root = configured
        .or_else(from_environment)
        .unwrap_or_else(|| home.join(folder));
    let dir = absolute(root.join(leaf));
    std::fs::canonicalize(&dir).unwrap_or(dir)
}

/// The folders an instance of `driver` keeps transcripts in.
fn instance_dirs(driver: &str, instance: &Value, home: &Path) -> Vec<PathBuf> {
    match driver {
        "claudeAgent" => vec![transcript_dir(Provider::Claude, instance, home)],
        "codex" => vec![transcript_dir(Provider::Codex, instance, home)],
        "githubCopilot" => vec![transcript_dir(Provider::Copilot, instance, home)],
        "pi" => vec![home.join(".pi/agent/sessions")],
        "opencode" => vec![home.join(".local/share/opencode")],
        "antigravity" => [
            ".gemini/antigravity",
            ".gemini/antigravity-cli",
            ".gemini/antigravity-ide",
            ".gemini/antigravity-backup",
            ".config/antigravity",
        ]
        .iter()
        .map(|dir| home.join(dir))
        .collect(),
        _ => Vec::new(),
    }
}

/// The sources of the enabled instances whose `usageAccess` is `allowed`, and a
/// `UsageAccessRequest` for each enabled instance that has not been asked yet. An instance
/// whose access was refused is neither read nor asked about.
fn sources(settings: &Value, home: &Path) -> (Vec<Source>, Vec<Value>) {
    let mut sources: Vec<Source> = Vec::new();
    let mut access_requests = Vec::new();
    for (driver, provider_name) in DRIVERS {
        let provider = match driver {
            "claudeAgent" => Some(Provider::Claude),
            "codex" => Some(Provider::Codex),
            "githubCopilot" => Some(Provider::Copilot),
            _ => None,
        };
        for (instance_id, instance) in enabled_instances(settings, driver) {
            let dirs = instance_dirs(driver, &instance, home);
            match instance.get("usageAccess").and_then(Value::as_str) {
                Some("allowed") => {
                    for dir in dirs {
                        if sources.iter().any(|source| {
                            source.provider_name == provider_name && source.dir == dir
                        }) {
                            continue;
                        }
                        sources.push(Source {
                            provider_name,
                            provider,
                            volume_id: provider.map(|_| scan::volume_id(&dir)).unwrap_or_default(),
                            dir,
                        });
                    }
                }
                None => access_requests.push(json!({
                    "instanceId": instance_id,
                    "driver": driver,
                    "provider": provider_name,
                    "paths": dirs,
                })),
                Some(_) => {}
            }
        }
    }
    (sources, access_requests)
}

/// The summary's `revision`, derived from the request.
fn revision(params: &Value) -> String {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    use sha2::{Digest as _, Sha256};
    let field = |key: &str| params.get(key).cloned().unwrap_or(Value::Null);
    let payload = json!([
        USAGE_CONTRACT_VERSION,
        params["timeZone"],
        params["sinceDay"],
        params["untilDay"],
        params["resolution"].as_str().unwrap_or("day"),
        field("sinceTime"),
        field("untilTime"),
        field("modelFilter"),
        []
    ])
    .to_string();
    URL_SAFE_NO_PAD.encode(Sha256::digest(payload.as_bytes()))
}

/// `T3CODE_HOST_ID`, else the identity saved in the base directory, else the hostname.
async fn host_id(base_dir: &Path) -> String {
    if let Some(explicit) = std::env::var("T3CODE_HOST_ID")
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
    {
        return explicit;
    }
    let hostname = hostname::get()
        .map(|v| v.to_string_lossy().into_owned())
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "localhost".into());
    let path = base_dir.join("usage-host-id");
    match tokio::fs::read_to_string(&path).await {
        Ok(value) if !value.trim().is_empty() => value.trim().to_owned(),
        _ => {
            let _ = tokio::fs::write(&path, format!("{hostname}\n")).await;
            hostname
        }
    }
}

fn retention_cutoff_ms(settings: &Value, now_ms: i64) -> i64 {
    match settings["usageHistoryRetentionDays"].as_f64() {
        Some(days) => (now_ms - (days * DAY_MS as f64) as i64).max(0),
        None if settings["usageHistoryRetentionDays"] == "unlimited" => 0,
        None => (now_ms - 92 * DAY_MS).max(0),
    }
}

fn scan_failed(error: impl std::fmt::Display) -> Value {
    read_error("scanFailed", format!("Usage scan failed: {error}"))
}

/// `UsageService.readSummary`: the `UsageSummary` for the requested window, or a `UsageReadError`.
pub(crate) async fn summary(state: &crate::AppState, params: &Value) -> Result<Value, Value> {
    let settings = state.settings.internal().unwrap_or_else(|_| json!({}));
    summarize(
        settings,
        &state.paths.state_dir,
        &state.paths.base_dir,
        params,
    )
    .await
}

async fn summarize(
    settings: Value,
    state_dir: &Path,
    base_dir: &Path,
    params: &Value,
) -> Result<Value, Value> {
    let started = crate::platform::monotonic_ms();
    let input = Input::parse(params)?;
    let service = UsageService::global();
    let host_id = host_id(base_dir).await;
    let scan_settings = scan::Settings {
        window: input.window.clone(),
        window_start_ms: input.window_start_ms,
        retention_cutoff_ms: retention_cutoff_ms(&settings, crate::auth_service::now()),
        aliases: resolve_model_aliases(&settings["usageModelAliases"]),
        overrides: pricing::override_rate_table(&settings["usagePriceOverrides"]),
        filter: input.filter.clone(),
    };

    let (sources, access_requests) = sources(&settings, &home_dir());

    let _scanning = service.scan_lock.lock().await;
    let collect = tokio::task::spawn_blocking(move || {
        let scanned = scan::collect(&service.files, sources, scan_settings.window_start_ms);
        let prepared = scan::prepare(&service.files, scanned, &scan_settings);
        (prepared, scan_settings)
    });
    let (_, collected) = tokio::join!(service.rates.ensure(state_dir, false), collect);
    let (prepared, scan_settings) = collected.map_err(scan_failed)?;
    service
        .rates
        .refresh_for_unlisted(state_dir, prepared.models.clone())
        .await;
    let rates = service.rates.snapshot();
    let table = rates.table.clone();
    let aggregated = tokio::task::spawn_blocking(move || {
        scan::aggregate(&service.files, prepared, &scan_settings, &table, &host_id)
    })
    .await
    .map_err(scan_failed)?;

    let mut summary = json!({
        "contractVersion": USAGE_CONTRACT_VERSION,
        "readAt": crate::auth_service::iso(crate::auth_service::now()),
        "timeZone": input.time_zone,
        "sinceDay": input.since_day,
        "untilDay": input.until_day,
        "buckets": aggregated.buckets,
        "sources": aggregated.sources,
        "pricing": rates.pricing,
        "scanDurationMs": crate::platform::monotonic_ms().saturating_sub(started),
        "accessRequests": access_requests,
        "revision": revision(params),
    });
    if let Some(filter) = &input.filter {
        summary["modelFilter"] = filter.to_json();
    }
    Ok(summary)
}

/// `UsageService.refreshRates`: refetch the price table unless it was fetched within the last minute.
pub(crate) async fn refresh_rates(state: &crate::AppState) -> Value {
    let service = UsageService::global();
    service.rates.ensure(&state.paths.state_dir, true).await;
    service.rates.snapshot().pricing
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_windows_the_reference_rejects() {
        let reason = |params: Value| {
            Input::parse(&params)
                .err()
                .map(|e| e["detail"].as_str().unwrap().to_owned())
        };
        let day = json!({"sinceDay":"2026-08-01","untilDay":"2026-08-07","timeZone":"UTC"});
        assert_eq!(reason(day.clone()), None);
        assert_eq!(
            reason(json!({"sinceDay":"2026-08-08","untilDay":"2026-08-07","timeZone":"UTC"})),
            Some("sinceDay '2026-08-08' is after untilDay '2026-08-07'".into())
        );
        let mut hourly = day.clone();
        hourly["resolution"] = json!("hour");
        assert_eq!(
            reason(hourly.clone()),
            Some("Hourly usage requires valid sinceTime and untilTime instants".into())
        );
        hourly["sinceTime"] = json!("2026-08-01T00:00:00Z");
        hourly["untilTime"] = json!("2026-08-02T00:00:01Z");
        assert_eq!(
            reason(hourly.clone()),
            Some("Hourly usage window must be greater than zero and at most 24 hours".into())
        );
        hourly["untilTime"] = json!("2026-08-02T00:00:00Z");
        let input = Input::parse(&hourly).unwrap();
        assert_eq!(
            input.window_start_ms,
            parse_iso_ms("2026-08-01T00:00:00Z").unwrap() - MTIME_SLACK_MS
        );
    }

    #[test]
    fn resolves_configured_environment_and_default_homes() {
        let home = Path::new("/home/someone");
        let settings = json!({"providerInstances":{
            "work":{"driver":"claudeAgent","usageAccess":"allowed","config":{"homePath":"~/work-claude"}},
            "off":{"driver":"codex","enabled":false,"usageAccess":"allowed","config":{"homePath":"/off"}},
            "other":{"driver":"codex","usageAccess":"allowed","environment":[{"name":"CODEX_HOME","value":"/srv/codex"}]}
        }});
        let (sources, _) = sources(&settings, home);
        let dirs: Vec<(Option<Provider>, &Path)> = sources
            .iter()
            .map(|source| (source.provider, source.dir.as_path()))
            .collect();
        assert!(dirs.contains(&(
            Some(Provider::Claude),
            Path::new("/home/someone/work-claude/projects")
        )));
        assert!(dirs.contains(&(Some(Provider::Codex), Path::new("/srv/codex/sessions"))));
        assert!(!dirs.iter().any(|(_, dir)| dir.starts_with("/off")));
    }

    #[test]
    fn reads_only_instances_allowed_to_and_asks_the_rest() {
        let home = Path::new("/home/someone");
        let settings = json!({"providerInstances":{
            "claudeAgent":{"driver":"claudeAgent","usageAccess":"allowed","config":{"homePath":"/c"}},
            "codex":{"driver":"codex","usageAccess":"denied"},
            "pi":{"driver":"pi","enabled":true},
            "opencode":{"driver":"opencode"}
        }});
        let (sources, requests) = sources(&settings, home);
        let read: Vec<(&str, &Path)> = sources
            .iter()
            .map(|source| (source.provider_name, source.dir.as_path()))
            .collect();
        assert_eq!(read, [("claude", Path::new("/c/projects"))]);
        assert_eq!(
            requests,
            [
                json!({"instanceId":"pi","driver":"pi","provider":"pi","paths":["/home/someone/.pi/agent/sessions"]})
            ]
        );
    }

    /// `T3_USAGE_SMOKE_ZONE=Asia/Shanghai cargo test --lib usage::tests::smoke -- --ignored --nocapture`
    /// reads this machine's transcripts for the last 7 days, twice.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "reads the real transcripts in $HOME and fetches the LiteLLM price table"]
    async fn smoke_reads_the_last_week_of_real_transcripts() {
        let zone = std::env::var("T3_USAGE_SMOKE_ZONE").unwrap_or_else(|_| "UTC".into());
        let now = crate::auth_service::now();
        let mut days = aggregate::DayFormatter::new(&zone);
        let mut day = |at: i64| format_day(days.day(at).unwrap());
        let params =
            json!({"sinceDay": day(now - 6 * DAY_MS), "untilDay": day(now), "timeZone": zone});
        let state = tempfile::tempdir().unwrap();
        for pass in ["cold", "warm"] {
            let started = std::time::Instant::now();
            let summary = summarize(json!({}), state.path(), state.path(), &params)
                .await
                .unwrap();
            let elapsed = started.elapsed();
            let buckets = summary["buckets"].as_array().unwrap();
            let mut models: std::collections::BTreeMap<String, (f64, u64, u64)> =
                Default::default();
            for bucket in buckets {
                let totals = &bucket["totals"];
                let tokens = [
                    "uncachedInputTokens",
                    "cachedInputTokens",
                    "cacheCreationTokens",
                    "outputTokens",
                ]
                .iter()
                .map(|key| totals[key].as_u64().unwrap())
                .sum::<u64>();
                let row = models
                    .entry(format!(
                        "{}/{}",
                        bucket["provider"].as_str().unwrap(),
                        bucket["model"].as_str().unwrap()
                    ))
                    .or_default();
                row.0 += bucket["costUsd"].as_f64().unwrap();
                row.1 += tokens;
                row.2 += bucket["records"].as_u64().unwrap();
            }
            let total: f64 = models.values().map(|row| row.0).sum();
            println!(
                "{pass}: {elapsed:?} (scanDurationMs {}), window {}..{} {zone}, {} buckets, US${total:.2}, pricing {}",
                summary["scanDurationMs"],
                params["sinceDay"].as_str().unwrap(),
                params["untilDay"].as_str().unwrap(),
                buckets.len(),
                summary["pricing"]
            );
            for (model, (cost, tokens, records)) in &models {
                println!("  {model}: US${cost:.2}, {tokens} tokens, {records} records");
            }
            for source in summary["sources"].as_array().unwrap() {
                if source["status"] != "missing" {
                    println!("  source {}", source);
                }
            }
        }
    }

    #[test]
    fn retention_follows_the_setting() {
        let now = 100 * DAY_MS;
        assert_eq!(
            retention_cutoff_ms(&json!({"usageHistoryRetentionDays":30}), now),
            70 * DAY_MS
        );
        assert_eq!(
            retention_cutoff_ms(&json!({"usageHistoryRetentionDays":"unlimited"}), now),
            0
        );
    }
}

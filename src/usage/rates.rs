//! The LiteLLM price table: fetched at most daily, saved under the state
//! directory, and served from that copy while a refresh runs or when offline
//! (`ensureRates` in `usage/UsageService.ts`).
use super::pricing::{is_unlisted_model, parse_rate_table, RateTable};
use serde_json::{json, Value};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

pub(crate) const LITELLM_RATES_URL: &str =
    "https://raw.githubusercontent.com/BerriAI/litellm/main/model_prices_and_context_window.json";
const LITELLM_RATES_API_URL: &str =
    "https://api.github.com/repos/BerriAI/litellm/contents/model_prices_and_context_window.json?ref=main";
const RATES_FILE_NAME: &str = "usage-model-rates.json";
const RATES_TTL_MS: i64 = 24 * 60 * 60 * 1000;
const RATES_REFRESH_FLOOR_MS: i64 = 60 * 1000;
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Status {
    Fresh,
    Cached,
    Unavailable,
}

struct State {
    table: Arc<RateTable>,
    fetched_at_ms: Option<i64>,
    last_failed_at_ms: Option<i64>,
    status: Status,
    loaded_saved: bool,
    background_refresh: bool,
    checked_unlisted: HashSet<String>,
}

/// One table and its pricing status, as a summary reports it.
pub(crate) struct Snapshot {
    pub table: Arc<RateTable>,
    pub pricing: Value,
}

pub(crate) struct Rates {
    state: Mutex<State>,
    fetch_lock: tokio::sync::Mutex<()>,
    http: reqwest::Client,
}

fn now_ms() -> i64 {
    crate::auth_service::now()
}

/// `{fetchedAtMs, document}`, as the reference saves it.
fn decode_saved(bytes: &[u8]) -> Option<(i64, RateTable)> {
    let saved: Value = serde_json::from_slice(bytes).ok()?;
    let fetched_at_ms = saved.get("fetchedAtMs")?.as_f64()? as i64;
    let table = parse_rate_table(saved.get("document")?);
    (!table.is_empty()).then_some((fetched_at_ms, table))
}

impl Rates {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(State {
                table: Arc::new(RateTable::new()),
                fetched_at_ms: None,
                last_failed_at_ms: None,
                status: Status::Unavailable,
                loaded_saved: false,
                background_refresh: false,
                checked_unlisted: HashSet::new(),
            }),
            fetch_lock: tokio::sync::Mutex::new(()),
            http: reqwest::Client::builder()
                .user_agent("t3code-server")
                .timeout(FETCH_TIMEOUT)
                .build()
                .unwrap_or_default(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn snapshot(&self) -> Snapshot {
        let state = self.lock();
        let status = match state.status {
            Status::Fresh => "fresh",
            Status::Cached => "cached",
            Status::Unavailable => "unavailable",
        };
        Snapshot {
            table: state.table.clone(),
            pricing: json!({
                "status": status,
                "source": LITELLM_RATES_URL,
                "fetchedAt": state.fetched_at_ms.map(crate::auth_service::iso),
                "knownModels": state.table.len(),
            }),
        }
    }

    async fn load_saved(&self, state_dir: &Path) {
        if std::mem::replace(&mut self.lock().loaded_saved, true) {
            return;
        }
        let path = state_dir.join(RATES_FILE_NAME);
        let Ok(bytes) = tokio::fs::read(&path).await else {
            return;
        };
        let Ok(Some((fetched_at_ms, table))) =
            tokio::task::spawn_blocking(move || decode_saved(&bytes)).await
        else {
            return;
        };
        let mut state = self.lock();
        if state.fetched_at_ms.is_none() {
            state.table = Arc::new(table);
            state.fetched_at_ms = Some(fetched_at_ms);
            state.status = Status::Cached;
        }
    }

    async fn fetch(&self, url: &str, accept: &str) -> Option<(Vec<u8>, RateTable)> {
        let response = self
            .http
            .get(url)
            .header(reqwest::header::ACCEPT, accept)
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?;
        let body = response.bytes().await.ok()?.to_vec();
        tokio::task::spawn_blocking(move || {
            let document = serde_json::from_slice::<Value>(&body).ok()?;
            let table = parse_rate_table(&document);
            (!table.is_empty()).then_some((body, table))
        })
        .await
        .ok()?
    }

    async fn fetch_and_save(&self, state_dir: &Path) {
        let started = now_ms();
        let mut fetched = self.fetch(LITELLM_RATES_URL, "application/json").await;
        if fetched.is_none() {
            fetched = self
                .fetch(LITELLM_RATES_API_URL, "application/vnd.github.raw+json")
                .await;
        }
        let Some((body, table)) = fetched else {
            let mut state = self.lock();
            state.last_failed_at_ms = Some(now_ms());
            if !state.table.is_empty() {
                state.status = Status::Cached;
            }
            return;
        };
        {
            let mut state = self.lock();
            state.table = Arc::new(table);
            state.fetched_at_ms = Some(started);
            state.last_failed_at_ms = None;
            state.status = Status::Fresh;
        }
        let path = state_dir.join(RATES_FILE_NAME);
        let _ = tokio::task::spawn_blocking(move || {
            let mut contents = format!("{{\"fetchedAtMs\":{started},\"document\":").into_bytes();
            contents.extend_from_slice(&body);
            contents.push(b'}');
            crate::server_runtime::write_atomically(&path, &contents)
        })
        .await;
    }

    fn settled(&self, max_age_ms: i64) -> bool {
        let state = self.lock();
        let now = now_ms();
        state.fetched_at_ms.is_some_and(|at| now - at < max_age_ms)
            || state
                .last_failed_at_ms
                .is_some_and(|at| now - at < RATES_REFRESH_FLOOR_MS)
    }

    /// Ready rates for a scan. A stale table that is already loaded refreshes in
    /// the background, so a slow fetch never stalls the usage page; `force` and a
    /// cold start wait for the fetch.
    pub(crate) async fn ensure(&'static self, state_dir: &Path, force: bool) {
        self.load_saved(state_dir).await;
        let max_age_ms = if force {
            RATES_REFRESH_FLOOR_MS
        } else {
            RATES_TTL_MS
        };
        if self.settled(max_age_ms) {
            return;
        }
        if !force {
            let mut state = self.lock();
            if !state.table.is_empty() {
                state.status = Status::Cached;
                if !std::mem::replace(&mut state.background_refresh, true) {
                    let state_dir: PathBuf = state_dir.to_path_buf();
                    tokio::spawn(async move {
                        {
                            let _fetching = self.fetch_lock.lock().await;
                            if !self.settled(RATES_TTL_MS) {
                                self.fetch_and_save(&state_dir).await;
                            }
                        }
                        self.lock().background_refresh = false;
                    });
                }
                return;
            }
        }
        let _fetching = self.fetch_lock.lock().await;
        if !self.settled(max_age_ms) {
            self.fetch_and_save(state_dir).await;
        }
    }

    /// A model released after the table was fetched would stay unpriced for a
    /// day; a scan that meets one refetches early, once per model.
    pub(crate) async fn refresh_for_unlisted(
        &'static self,
        state_dir: &Path,
        models: HashSet<String>,
    ) {
        let unlisted: Vec<String> = {
            let state = self.lock();
            models
                .into_iter()
                .filter(|model| {
                    !state.checked_unlisted.contains(model)
                        && is_unlisted_model(&state.table, model)
                })
                .collect()
        };
        if unlisted.is_empty() {
            return;
        }
        self.ensure(state_dir, true).await;
        let mut state = self.lock();
        // A failed fetch leaves the models unchecked, so a later scan tries again.
        if state
            .fetched_at_ms
            .is_some_and(|at| now_ms() - at < RATES_REFRESH_FLOOR_MS)
        {
            state.checked_unlisted.extend(unlisted);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_the_saved_table_and_rejects_an_empty_one() {
        let saved = br#"{"fetchedAtMs":1786060800000,"document":{"m":{"input_cost_per_token":1e-6,"output_cost_per_token":2e-6}}}"#;
        let (fetched_at_ms, table) = decode_saved(saved).unwrap();
        assert_eq!(fetched_at_ms, 1_786_060_800_000);
        assert!(table.contains_key("m"));
        assert!(decode_saved(br#"{"fetchedAtMs":1,"document":{}}"#).is_none());
        assert!(decode_saved(b"not json").is_none());
    }
}

//! Wire data for the 2026 annual recap. Use a read-only snapshot of statev2.
//! Only model names in the bundled public catalog may leave the host.
use super::{
    pricing::{lookup_rate, RateTable},
    record::parse_iso_ms,
};
use indexmap::IndexMap;
use rusqlite::{Connection, OpenFlags, Row};
use serde_json::{json, Value};
use std::collections::HashMap;

const FROM: &str = "2026-01-01T00:00:00.000Z";
const UNTIL: &str = "2026-12-22T00:00:00.000Z";
const COMPARED_FROM: &str = "2026-11-22T00:00:00.000Z";

const PROMPTS: &str = r#"
    SELECT
      message.message_id AS "messageId",
      message.thread_id AS "threadId",
      message.created_at AS "sentAt",
      json_extract(message.payload_json, '$.creationSource') AS "source",
      substr(ltrim(json_extract(message.payload_json, '$.text')), 1, 1) = '/' AS "firstCharacter",
      run.run_id AS "runId",
      COALESCE(run.provider, thread.default_provider) AS "driver",
      json_extract(COALESCE(run.payload_json, thread.payload_json), '$.modelSelection.model')
        AS "model"
    FROM orchestration_v2_projection_messages AS message
    JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = message.thread_id
    LEFT JOIN orchestration_v2_projection_runs AS run ON run.run_id = message.run_id
    WHERE message.role = 'user'
      AND message.created_at >= ?1
      AND message.created_at < ?2
      AND json_extract(message.payload_json, '$.createdBy') = 'user'
      -- A scheduled task sends its prompt as the person who made it.
      AND json_extract(message.payload_json, '$.scheduledTaskId') IS NULL
      -- Imported history was typed in another app or on another computer.
      AND NOT (
        run.run_id IS NULL
        AND (message.thread_id LIKE 'import:%' OR message.thread_id LIKE 'thread:import:%')
      )"#;

const SETTLED: &str = r#"
    SELECT thread_id AS "threadId", json_extract(payload_json, '$.settledAt') AS "settledAt"
    FROM orchestration_v2_projection_threads
    WHERE json_extract(payload_json, '$.settledAt') >= ?1
      AND json_extract(payload_json, '$.settledAt') < ?2"#;

const TURNS: &str = r#"
    SELECT
      turn.thread_id AS "threadId",
      turn.started_at AS "startedAt",
      turn.completed_at AS "endedAt",
      json_extract(turn.payload_json, '$.turnTokenUsage.usageStatus') AS "usageStatus",
      COALESCE(
        json_extract(turn.payload_json, '$.turnTokenUsage.models[0]'),
        json_extract(turn.payload_json, '$.model'),
        json_extract(thread.payload_json, '$.modelSelection.model')
      ) AS "model",
      thread.default_provider AS "driver",
      COALESCE(ran.driver, ran.provider, thread.default_provider) AS "ranBy",
      json_extract(turn.payload_json, '$.turnTokenUsage.localCommand') AS "localCommand",
      json_extract(turn.payload_json, '$.turnTokenUsage.inputTokens') AS "inputTokens",
      json_extract(turn.payload_json, '$.turnTokenUsage.cachedInputTokens') AS "cachedInputTokens",
      json_extract(turn.payload_json, '$.turnTokenUsage.cacheCreationTokens') AS "cacheCreationTokens",
      json_extract(turn.payload_json, '$.turnTokenUsage.outputTokens') AS "outputTokens"
    FROM orchestration_v2_projection_provider_turns AS turn
    JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = turn.thread_id
    LEFT JOIN orchestration_v2_projection_provider_threads AS ran
      ON ran.provider_thread_id = turn.provider_thread_id
    WHERE thread.deleted_at IS NULL
      AND turn.completed_at >= ?1
      AND turn.completed_at < ?2"#;

const TASKS: &str = r#"
    SELECT
      task.thread_id AS "threadId",
      task.completed_at AS "endedAt",
      run.provider AS "fromDriver",
      json_extract(run.payload_json, '$.modelSelection.model') AS "fromModel",
      task.driver AS "toDriver",
      json_extract(task.payload_json, '$.model') AS "toModel"
    FROM orchestration_v2_projection_subagents AS task
    LEFT JOIN orchestration_v2_projection_runs AS run ON run.run_id = task.run_id
    WHERE task.origin = 'app_owned'
      AND task.completed_at >= ?1
      AND task.completed_at < ?2"#;

fn family(driver: &str, model: &str) -> &'static str {
    let lower = model.to_ascii_lowercase();
    for (token, family) in [
        ("claude", "claude"),
        ("gemini", "gemini"),
        ("gpt", "codex"),
        ("codex", "codex"),
        ("grok", "cursor"),
        ("muse", "muse"),
    ] {
        if lower.contains(token) {
            return family;
        }
    }
    match driver {
        "claudeAgent" => "claude",
        "antigravity" => "gemini",
        "codex" => "codex",
        "cursor" => "cursor",
        "githubCopilot" => "githubCopilot",
        "opencode" => "opencode",
        "kiro" => "kiro",
        "muse" => "muse",
        "pi" => "pi",
        "fx" => "fx",
        _ => "other",
    }
}

struct Catalog {
    names: HashMap<String, String>,
    models: IndexMap<String, &'static str>,
    aliases: HashMap<String, String>,
}

impl Catalog {
    fn new(aliases: HashMap<String, String>) -> Self {
        let mut names = HashMap::new();
        for provider in crate::model_manifest::BUNDLED["providers"]
            .as_object()
            .into_iter()
            .flat_map(|p| p.values())
        {
            for m in provider["models"].as_array().into_iter().flatten() {
                if let (Some(slug), Some(name)) = (m["slug"].as_str(), m["name"].as_str()) {
                    names.insert(slug.to_owned(), name.to_owned());
                }
            }
        }
        Self {
            names,
            models: IndexMap::new(),
            aliases,
        }
    }

    fn identify(&mut self, driver: &str, raw: &str) -> (Option<usize>, &'static str) {
        let slug = self.aliases.get(raw).map(String::as_str).unwrap_or(raw);
        let slug = slug.rsplit('/').next().unwrap_or(slug);
        let Some(name) = self.names.get(slug) else {
            return (None, family(driver, raw));
        };
        let entry = self.models.entry(name.clone());
        let index = entry.index();
        (Some(index), *entry.or_insert_with(|| family(driver, slug)))
    }
}

fn scan(
    conn: &Connection,
    query: &str,
    mut add: impl FnMut(&Row<'_>) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let mut stmt = conn.prepare(query)?;
    let mut rows = stmt.query([FROM, UNTIL])?;
    while let Some(row) = rows.next()? {
        add(row)?;
    }
    Ok(())
}

fn text<'a>(row: &'a Row<'_>, name: &str) -> &'a str {
    row.get_ref(name)
        .ok()
        .and_then(|r| r.as_str().ok())
        .unwrap_or_default()
}

fn time(row: &Row<'_>, column: &str) -> Option<i64> {
    parse_iso_ms(text(row, column)).filter(|v| *v >= 0)
}

fn read(
    conn: &Connection,
    aliases: HashMap<String, String>,
    rates: &RateTable,
) -> rusqlite::Result<Value> {
    let mut threads: IndexMap<String, ()> = IndexMap::new();
    let mut thread = |row: &Row<'_>| threads.insert_full(text(row, "threadId").to_owned(), ()).0;
    let mut catalog = Catalog::new(aliases);
    let mut turns = Vec::new();
    let mut total: IndexMap<(usize, Option<usize>, String), f64> = IndexMap::new();
    let mut by_day: IndexMap<(usize, i64), f64> = IndexMap::new();
    let mut earliest: i64 = i64::MAX;
    let compared_from = parse_iso_ms(COMPARED_FROM).unwrap();
    scan(conn, TURNS, |row| {
        let Some(end) = time(row, "endedAt") else {
            return Ok(());
        };
        if end >= compared_from {
            if let Some(start) = time(row, "startedAt") {
                turns.push((thread(row), start, end));
            }
        }
        if rates.is_empty()
            || text(row, "usageStatus") != "complete"
            || row.get::<_, bool>("localCommand").unwrap_or(false)
        {
            return Ok(());
        }
        let raw = text(row, "model");
        let Some(rate) = lookup_rate(rates, raw)
            .or_else(|| catalog.aliases.get(raw).and_then(|a| lookup_rate(rates, a)))
        else {
            return Ok(());
        };
        let count = |key: &str| row.get::<_, f64>(key).unwrap_or(0.0).max(0.0);
        let input = count("inputTokens");
        let read = count("cachedInputTokens").min(input);
        let created = count("cacheCreationTokens").min(input - read);
        let rate = rate.speeds.standard;
        let usd = (input - read - created) * rate.input
            + read * rate.cache_read
            + created * rate.cache_creation
            + count("outputTokens") * rate.output;
        if usd.is_finite() && usd > 0.0 {
            let t = thread(row);
            let driver = text(row, "ranBy");
            let (index, _) = catalog.identify(driver, raw);
            earliest = earliest.min(end);
            *total.entry((t, index, driver.to_owned())).or_default() += usd;
            *by_day.entry((t, end - end % 86_400_000)).or_default() += usd;
        }
        Ok(())
    })?;
    let mut prompts = Vec::new();
    scan(conn, PROMPTS, |row| {
        let Some(at) = time(row, "sentAt") else {
            return Ok(());
        };
        let (index, f) = catalog.identify(text(row, "driver"), text(row, "model"));
        let mut prompt = json!({"t":thread(row),"at":at,"f":f});
        let run = !text(row, "runId").is_empty();
        if let Some(m) = index.filter(|_| run) {
            prompt["m"] = json!(m);
        }
        if text(row, "source") == "mobile" {
            prompt["phone"] = json!(1);
        }
        if row.get::<_, bool>("firstCharacter").unwrap_or(false)
            || text(row, "messageId").starts_with("async-answer:")
            || (run && text(row, "source") == "server")
        {
            prompt["untyped"] = json!(1);
        }
        prompts.push(prompt);
        Ok(())
    })?;
    prompts.sort_by_key(|p| p["at"].as_i64());
    let mut settled = Vec::new();
    scan(conn, SETTLED, |row| {
        if let Some(at) = time(row, "settledAt") {
            settled.push((thread(row), at));
        }
        Ok(())
    })?;
    let mut tasks = Vec::new();
    scan(conn, TASKS, |row| {
        let Some(at) = time(row, "endedAt") else {
            return Ok(());
        };
        let mut task = json!({"t":thread(row),"at":at});
        for (key, d, m) in [
            ("from", "fromDriver", "fromModel"),
            ("to", "toDriver", "toModel"),
        ] {
            if let (Some(i), _) = catalog.identify(text(row, d), text(row, m)) {
                task[key] = json!(i);
            }
        }
        tasks.push(task);
        Ok(())
    })?;
    let mut report = json!({
        "prompts":prompts,"tasks":tasks,"settled":settled,"turns":turns,
        "threads":threads.into_keys().collect::<Vec<_>>(),
        "models":catalog.models.into_iter().map(|(name,family)|json!({"name":name,"family":family})).collect::<Vec<_>>(),
    });
    if !rates.is_empty() {
        let round = |usd: f64| (usd * 100.0).round() / 100.0;
        let items = total
            .into_iter()
            .filter_map(|((t, m, d), usd)| {
                let usd = round(usd);
                let mut item = json!({"t":t,"d":d,"usd":usd});
                if let Some(m) = m {
                    item["m"] = json!(m);
                }
                (usd > 0.0).then_some(item)
            })
            .collect::<Vec<_>>();
        let days = by_day
            .into_iter()
            .filter_map(|((t, day), usd)| {
                let usd = round(usd);
                (usd > 0.0).then_some((t, day, usd))
            })
            .collect::<Vec<_>>();
        report["spend"] =
            json!({"since":if earliest==i64::MAX {0}else{earliest},"items":items,"byDay":days});
    }
    Ok(report)
}

pub(crate) async fn history(state: &crate::AppState) -> Result<Value, ()> {
    let db = state.paths.database_dir.join(crate::statev2::FILE_NAME);
    let settings = state.settings.internal().map_err(|_| ())?;
    let aliases = super::resolve_model_aliases(&settings["usageModelAliases"]);
    let rates = super::UsageService::global().rates.snapshot().table;
    tokio::task::spawn_blocking(move || {
        let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let snapshot = conn.unchecked_transaction()?;
        read(&snapshot, aliases, &rates)
    })
    .await
    .map_err(|_| ())?
    .map_err(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_current_schema_without_a_price_feed() {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::statev2::open(dir.path()).unwrap();
        assert_eq!(
            read(&db, HashMap::new(), &RateTable::new()).unwrap(),
            json!({"models":[],"threads":[],"turns":[],"prompts":[],"settled":[],"tasks":[]}),
        );
    }

    #[test]
    fn private_models_and_message_contents_stay_local_and_cache_rates_are_applied() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(r#"
            CREATE TABLE orchestration_v2_projection_threads(thread_id,default_provider,payload_json,deleted_at);
            INSERT INTO orchestration_v2_projection_threads VALUES
              ('t','codex','{"settledAt":"2026-12-06T12:00:00.000Z","title":"private-title"}',NULL);
            CREATE TABLE orchestration_v2_projection_runs(run_id,provider,payload_json);
            INSERT INTO orchestration_v2_projection_runs VALUES
              ('r','codex','{"modelSelection":{"model":"private-model"}}');
            CREATE TABLE orchestration_v2_projection_messages(message_id,thread_id,created_at,payload_json,run_id,role);
            INSERT INTO orchestration_v2_projection_messages VALUES
              ('a','t','2026-12-01T12:00:00.000Z','{"text":" /private-text","createdBy":"user","creationSource":"mobile"}','r','user'),
              ('b','t','2026-12-02T12:00:00.000Z','{"createdBy":"user","scheduledTaskId":"job"}','r','user'),
              ('c','t','2026-12-22T00:00:00.000Z','{"createdBy":"user"}','r','user'),
              ('d','t','2026-12-02T12:00:00.000Z','{"createdBy":"server"}','r','user');
            CREATE TABLE orchestration_v2_projection_provider_threads(provider_thread_id,driver,provider);
            CREATE TABLE orchestration_v2_projection_provider_turns(thread_id,started_at,completed_at,payload_json,provider_thread_id);
            INSERT INTO orchestration_v2_projection_provider_turns VALUES
              ('t','2026-12-01T12:00:00.000Z','2026-12-01T12:05:00.000Z',
              '{"model":"private-model","turnTokenUsage":{"usageStatus":"complete","inputTokens":1000000,"outputTokens":100000,"cachedInputTokens":500000}}','p');
            CREATE TABLE orchestration_v2_projection_subagents(thread_id,completed_at,driver,payload_json,run_id,origin);
            INSERT INTO orchestration_v2_projection_subagents VALUES
              ('t','2026-12-03T12:00:00.000Z','codex','{"model":"private-agent"}','r','app_owned');
        "#).unwrap();
        let rates = super::super::pricing::override_rate_table(&json!({"private-model":{
            "inputCostPerMillionTokens":2,"outputCostPerMillionTokens":4,"cacheReadCostPerMillionTokens":0.2
        }}));
        let report = read(&db, HashMap::new(), &rates).unwrap();
        assert!(!report.to_string().contains("private-"));
        assert_eq!(report["threads"], json!(["t"]));
        assert_eq!(report["models"], json!([]));
        assert_eq!(
            report["prompts"],
            json!([{"t":0,"f":"codex","at":parse_iso_ms("2026-12-01T12:00:00.000Z"),"phone":1,"untyped":1}])
        );
        for key in ["settled", "turns", "tasks"] {
            assert_eq!(report[key].as_array().unwrap().len(), 1);
        }
        assert_eq!(
            report["spend"]["items"],
            json!([{"t":0,"d":"codex","usd":1.5}])
        );
        assert_eq!(report["spend"]["byDay"][0][2], 1.5);
    }
}

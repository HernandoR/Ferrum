//! Read each transcript directory through the per-file cache, then total the
//! window (`scanTranscriptDir` and `scanSummary` in `usage/UsageService.ts`).
use super::aggregate::{Aggregator, DayFormatter, ModelFilter, Window};
use super::pricing::RateTable;
use super::reader::{
    list_transcript_files, parallel_map, read_transcript_records, ParsePosition, TranscriptFile,
};
use super::record::{Provider, UsageRecord};
use indexmap::IndexMap;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::SystemTime,
};

const READ_THREADS: usize = 8;

/// One transcript's parse, reused while its size and mtime stay the same.
#[derive(Debug)]
pub(crate) struct CachedFile {
    provider: Provider,
    size: u64,
    mtime: SystemTime,
    mtime_ms: i64,
    records: Vec<UsageRecord>,
    tail_records: Vec<UsageRecord>,
    malformed_records: Vec<i64>,
    position: ParsePosition,
}

impl CachedFile {
    fn record(&self, index: usize) -> &UsageRecord {
        self.records
            .get(index)
            .unwrap_or_else(|| &self.tail_records[index - self.records.len()])
    }

    fn all_records(&self) -> impl Iterator<Item = &UsageRecord> {
        self.records.iter().chain(&self.tail_records)
    }
}

/// Parsed transcripts by path, in the order they were first read.
pub(crate) type FileCache = IndexMap<PathBuf, Arc<CachedFile>>;

/// A transcript directory the summary reports. Only Claude and Codex are read;
/// the other providers are listed with what exists on disk.
pub(crate) struct Source {
    pub provider_name: &'static str,
    pub provider: Option<Provider>,
    pub dir: PathBuf,
    pub volume_id: String,
}

/// Merges copies of a keyed record within one file into its first copy.
fn dedupe_within_file(records: Vec<UsageRecord>) -> Vec<UsageRecord> {
    let mut kept: Vec<UsageRecord> = Vec::with_capacity(records.len());
    let mut first: HashMap<Arc<str>, usize> = HashMap::new();
    for record in records {
        if let Some(key) = &record.dedupe_key {
            if let Some(&index) = first.get(key) {
                kept[index] = super::aggregate::merge_usage_copies(&kept[index], &record);
                continue;
            }
            first.insert(key.clone(), kept.len());
        }
        kept.push(record);
    }
    kept
}

enum FileRead {
    Hit(Arc<CachedFile>),
    Parsed(Arc<CachedFile>),
    /// A read failure is not an empty transcript; the last good parse still counts.
    Failed(Option<Arc<CachedFile>>),
}

fn read_file(
    file: &TranscriptFile,
    provider: Provider,
    cached: Option<Arc<CachedFile>>,
) -> FileRead {
    // Provider is part of the identity: another parser's read of the same path is not reused.
    let cached = cached.filter(|entry| entry.provider == provider);
    if let Some(entry) = cached
        .as_ref()
        .filter(|entry| entry.size == file.size && entry.mtime == file.mtime)
    {
        return FileRead::Hit(entry.clone());
    }
    // Only a strictly grown file may resume; same size with a new mtime is rewritten content.
    let resume_from = cached
        .as_ref()
        .filter(|entry| file.size > entry.size)
        .map(|entry| &entry.position);
    let Some(parsed) = read_transcript_records(&file.path, provider, resume_from) else {
        return FileRead::Failed(cached);
    };
    let mut records = match (&cached, parsed.resumed) {
        (Some(entry), true) => entry.records.clone(),
        _ => Vec::new(),
    };
    records.extend(parsed.records);
    FileRead::Parsed(Arc::new(CachedFile {
        provider,
        size: file.size,
        mtime: file.mtime,
        mtime_ms: file.mtime_ms,
        records: dedupe_within_file(records),
        tail_records: parsed.tail_records,
        malformed_records: parsed.malformed_records,
        position: parsed.position,
    }))
}

pub(crate) struct ScannedSource {
    pub source: Source,
    /// None when the directory does not exist.
    files: Option<Vec<Arc<CachedFile>>>,
    live_paths: HashSet<PathBuf>,
    unread: usize,
}

/// Lists and reads one directory's transcripts written since `window_start_ms`,
/// updating the cache with every file that changed.
fn scan_source(cache: &Mutex<FileCache>, source: Source, window_start_ms: i64) -> ScannedSource {
    let lock = || cache.lock().unwrap_or_else(|e| e.into_inner());
    let Some(provider) = source.provider.filter(|_| source.dir.is_dir()) else {
        return ScannedSource {
            files: source.dir.exists().then(Vec::new),
            source,
            live_paths: HashSet::new(),
            unread: 0,
        };
    };
    let mut listing = list_transcript_files(&source.dir, window_start_ms);
    if provider == Provider::Copilot {
        listing.files.retain(|file| {
            file.path
                .file_name()
                .is_some_and(|name| name == "events.jsonl")
        });
    }
    let previous: Vec<Option<Arc<CachedFile>>> = {
        let cache = lock();
        listing
            .files
            .iter()
            .map(|file| cache.get(&file.path).cloned())
            .collect()
    };
    let jobs: Vec<(&TranscriptFile, Option<Arc<CachedFile>>)> =
        listing.files.iter().zip(previous).collect();
    let reads = parallel_map(&jobs, READ_THREADS, |(file, cached)| {
        read_file(file, provider, cached.clone())
    });
    let mut unread = listing.failed_paths;
    let mut files = Vec::new();
    let live_paths: HashSet<PathBuf> = listing.files.iter().map(|f| f.path.clone()).collect();
    {
        let mut cache = lock();
        for (file, read) in listing.files.iter().zip(reads) {
            match read {
                FileRead::Hit(entry) => files.push(entry),
                FileRead::Parsed(entry) => {
                    cache.insert(file.path.clone(), entry.clone());
                    // A successfully read archive replaces the original's saved records.
                    let path = file.path.to_string_lossy();
                    if let Some(original) = path.strip_suffix(".zst") {
                        let original = PathBuf::from(original);
                        if !live_paths.contains(&original) {
                            cache.shift_remove(&original);
                        }
                    }
                    files.push(entry);
                }
                FileRead::Failed(entry) => {
                    unread += 1;
                    files.extend(entry);
                }
            }
        }
    }
    ScannedSource {
        source,
        files: Some(files),
        live_paths,
        unread,
    }
}

pub(crate) fn collect(
    cache: &Mutex<FileCache>,
    sources: Vec<Source>,
    window_start_ms: i64,
) -> Vec<ScannedSource> {
    sources
        .into_iter()
        .map(|source| scan_source(cache, source, window_start_ms))
        .collect()
}

/// A file's records that can count in the window: keyed copies outside it still
/// claim their key, so a later copy is not counted.
struct KeptFile {
    entry: Arc<CachedFile>,
    records: Vec<usize>,
    malformed: usize,
}

pub(crate) struct PreparedSource {
    scanned: ScannedSource,
    files: Vec<KeptFile>,
}

pub(crate) struct Prepared {
    sources: Vec<PreparedSource>,
    /// The models the window prices, after aliases, for the unlisted-model refresh.
    pub models: HashSet<String>,
}

pub(crate) struct Settings {
    pub window: Window,
    pub window_start_ms: i64,
    pub retention_cutoff_ms: i64,
    pub aliases: HashMap<String, String>,
    pub overrides: RateTable,
    pub filter: Option<ModelFilter>,
}

/// Picks each directory's files and records for the window, including saved
/// parses of transcripts deleted since they were read.
pub(crate) fn prepare(
    cache: &Mutex<FileCache>,
    scanned: Vec<ScannedSource>,
    settings: &Settings,
) -> Prepared {
    let retained_since_ms = settings.window_start_ms.max(settings.retention_cutoff_ms);
    let mut days = DayFormatter::new(&settings.window.time_zone);
    let mut models = HashSet::new();
    let mut sources = Vec::new();
    for scanned in scanned {
        let mut entries: Vec<Arc<CachedFile>> = Vec::new();
        if let Some(provider) = scanned.source.provider {
            entries.extend(scanned.files.iter().flatten().cloned());
            let cache = cache.lock().unwrap_or_else(|e| e.into_inner());
            for (path, entry) in cache.iter() {
                if entry.provider == provider
                    && entry.mtime_ms >= retained_since_ms
                    && !scanned.live_paths.contains(path)
                    && path.starts_with(&scanned.source.dir)
                {
                    entries.push(entry.clone());
                }
            }
        }
        let mut files = Vec::new();
        for entry in entries {
            let records: Vec<usize> = entry
                .all_records()
                .enumerate()
                .filter(|(_, record)| {
                    record.dedupe_key.is_some()
                        || settings.window.contains(&mut days, record.timestamp_ms)
                })
                .map(|(index, _)| index)
                .collect();
            let malformed = entry
                .malformed_records
                .iter()
                .filter(|&&at| settings.window.contains(&mut days, at))
                .count();
            if records.is_empty() && malformed == 0 {
                continue;
            }
            for &index in &records {
                let model = &*entry.record(index).model;
                let model = settings.aliases.get(model).map_or(model, String::as_str);
                if !settings.overrides.contains_key(model.trim()) {
                    models.insert(model.to_owned());
                }
            }
            files.push(KeptFile {
                entry,
                records,
                malformed,
            });
        }
        sources.push(PreparedSource { scanned, files });
    }
    Prepared { sources, models }
}

fn malformed_warning(count: usize) -> String {
    format!(
        "{count} malformed or inconsistent usage record(s) were skipped; usage may be incomplete."
    )
}

pub(crate) struct Aggregated {
    pub buckets: Vec<Value>,
    pub sources: Vec<Value>,
}

/// Totals the prepared files into buckets and reports each source.
pub(crate) fn aggregate(
    cache: &Mutex<FileCache>,
    prepared: Prepared,
    settings: &Settings,
    rates: &RateTable,
    host_id: &str,
) -> Aggregated {
    // A Codex rollout that moved after it was read leaves a copy in both places, so
    // a session in several files is deduplicated by event.
    let mut first_file: HashMap<&str, usize> = HashMap::new();
    let mut shared_sessions: HashSet<&str> = HashSet::new();
    let all_files = prepared.sources.iter().flat_map(|source| &source.files);
    for (index, file) in all_files.enumerate() {
        if file.entry.provider != Provider::Codex {
            continue;
        }
        for record in file.entry.all_records() {
            if record.session_id.is_empty() {
                continue;
            }
            match first_file.get(&*record.session_id) {
                None => {
                    first_file.insert(&record.session_id, index);
                }
                Some(&first) if first != index => {
                    shared_sessions.insert(&record.session_id);
                }
                Some(_) => {}
            }
        }
    }

    let mut aggregator = Aggregator::new(
        &settings.window,
        rates,
        &settings.overrides,
        &settings.aliases,
        settings.filter.as_ref(),
    );
    let mut sources = Vec::new();
    for prepared_source in &prepared.sources {
        let scanned = &prepared_source.scanned;
        let source_path: Arc<str> = Arc::from(scanned.source.dir.to_string_lossy().as_ref());
        let (mut scanned_files, mut skipped_files, mut malformed_records) = (0, 0, 0);
        let mut sessions: HashSet<Arc<str>> = HashSet::new();
        for file in &prepared_source.files {
            malformed_records += file.malformed;
            if file.records.is_empty() {
                skipped_files += 1;
                continue;
            }
            scanned_files += 1;
            let mut occurrences: HashMap<String, usize> = HashMap::new();
            for &index in &file.records {
                let record = file.entry.record(index);
                let keyed;
                let record = if record.provider == Provider::Codex
                    && shared_sessions.contains(&*record.session_id)
                {
                    // Dedupe moved copies, but keep repeated equal events within a file.
                    let key = json!([
                        record.provider.as_str(),
                        &*record.session_id,
                        record.timestamp_ms,
                        &*record.model,
                        record.totals.to_json(),
                    ])
                    .to_string();
                    let occurrence = occurrences.entry(key.clone()).or_default();
                    *occurrence += 1;
                    keyed = UsageRecord {
                        dedupe_key: Some(Arc::from(format!("{key}:{occurrence}"))),
                        ..record.clone()
                    };
                    &keyed
                } else {
                    record
                };
                if aggregator.add(record, &source_path) && !record.session_id.is_empty() {
                    sessions.insert(record.session_id.clone());
                }
            }
        }
        sources.push(source_json(
            scanned,
            host_id,
            scanned_files,
            skipped_files,
            malformed_records,
            sessions.len(),
        ));
    }

    // Saved parses older than the retention window are dropped.
    cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .retain(|_, entry| entry.mtime_ms >= settings.retention_cutoff_ms);

    Aggregated {
        buckets: aggregator.finish(),
        sources,
    }
}

fn source_json(
    scanned: &ScannedSource,
    host_id: &str,
    scanned_files: usize,
    skipped_files: usize,
    malformed_records: usize,
    distinct_sessions: usize,
) -> Value {
    let missing = scanned.files.is_none();
    let (status, message) = if scanned.unread > 0 {
        (
            Some("partial"),
            Some(format!(
                "{} transcript path(s) could not be read; usage may be incomplete.",
                scanned.unread
            )),
        )
    } else {
        (None, None)
    };
    let source_message =
        message.or_else(|| missing.then(|| "No transcript directory on this environment.".into()));
    let status = if missing && scanned_files == 0 {
        "missing"
    } else if malformed_records > 0 {
        match status {
            None | Some("ok") => "partial",
            Some(status) => status,
        }
    } else {
        status.unwrap_or("ok")
    };
    let message = if malformed_records > 0 {
        let warning = malformed_warning(malformed_records);
        Some(match source_message {
            Some(message) => format!("{message} {warning}"),
            None => warning,
        })
    } else {
        source_message
    };
    json!({
        "fingerprint": {
            "hostId": host_id,
            "provider": scanned.source.provider_name,
            "resolvedHomePath": scanned.source.dir.to_string_lossy(),
            "volumeId": scanned.source.volume_id,
        },
        "status": status,
        "scannedFiles": scanned_files,
        "skippedFiles": skipped_files,
        "malformedRecords": malformed_records,
        "distinctSessions": distinct_sessions,
        "message": message,
    })
}

/// Device and inode of a transcript directory, so machines sharing a hostname and path stay apart.
pub(crate) fn volume_id(dir: &Path) -> String {
    std::fs::metadata(dir)
        .map(|metadata| super::reader::file_id(&metadata))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage::aggregate::parse_day;
    use serde_json::json;

    fn claude_line(id: u32, output: u32, session: &str, timestamp: &str) -> String {
        format!(
            "{}\n",
            json!({"type":"assistant","timestamp":timestamp,"requestId":format!("req_{id}"),
                "sessionId":session,"message":{"id":format!("msg_{id}"),"model":"claude-fable-5",
                "usage":{"input_tokens":10,"output_tokens":output}}})
        )
    }

    fn settings(time_zone: &str, since: &str, until: &str) -> Settings {
        Settings {
            window: Window {
                time_zone: time_zone.into(),
                since_day: parse_day(since).unwrap(),
                until_day: parse_day(until).unwrap(),
                hourly: None,
            },
            window_start_ms: 0,
            retention_cutoff_ms: 0,
            aliases: HashMap::new(),
            overrides: RateTable::new(),
            filter: None,
        }
    }

    fn run(cache: &Mutex<FileCache>, dir: &Path, settings: &Settings) -> Aggregated {
        let source = Source {
            provider_name: "claude",
            provider: Some(Provider::Claude),
            dir: dir.to_path_buf(),
            volume_id: String::new(),
        };
        let scanned = collect(cache, vec![source], settings.window_start_ms);
        let prepared = prepare(cache, scanned, settings);
        aggregate(cache, prepared, settings, &RateTable::new(), "host")
    }

    #[test]
    fn counts_a_message_copied_into_a_resumed_transcript_once() {
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("project");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::write(
            project.join("a.jsonl"),
            claude_line(1, 5, "s1", "2026-08-01T10:00:00Z")
                + &claude_line(1, 9, "s1", "2026-08-01T10:00:00Z")
                + &claude_line(2, 7, "s1", "2026-08-01T11:00:00Z"),
        )
        .unwrap();
        std::fs::write(
            project.join("b.jsonl"),
            claude_line(1, 9, "s2", "2026-08-01T10:00:00Z")
                + &claude_line(3, 11, "s2", "2026-08-03T10:00:00Z"),
        )
        .unwrap();
        let cache = Mutex::new(FileCache::new());
        let settings = settings("UTC", "2026-08-01", "2026-08-01");
        let summary = run(&cache, dir.path(), &settings);
        assert_eq!(summary.buckets.len(), 1);
        let bucket = &summary.buckets[0];
        assert_eq!(bucket["records"], 2);
        assert_eq!(bucket["totals"]["outputTokens"], 16);
        assert_eq!(bucket["costSource"], "unpriced");
        assert_eq!(bucket["sessions"], 1);
        assert_eq!(bucket["sourcePath"], dir.path().to_string_lossy().as_ref());
        let source = &summary.sources[0];
        assert_eq!(source["status"], "ok");
        assert_eq!(source["scannedFiles"], 2);
        assert_eq!(source["distinctSessions"], 1);

        // A repeat scan reuses the cache and gives the same answer.
        let again = run(&cache, dir.path(), &settings);
        assert_eq!(again.buckets, summary.buckets);
    }

    #[test]
    fn keeps_the_usage_of_a_transcript_deleted_after_it_was_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.jsonl");
        std::fs::write(&path, claude_line(1, 5, "s1", "2026-08-01T10:00:00Z")).unwrap();
        let cache = Mutex::new(FileCache::new());
        let settings = settings("UTC", "2026-08-01", "2026-08-01");
        run(&cache, dir.path(), &settings);
        std::fs::remove_file(&path).unwrap();
        let summary = run(&cache, dir.path(), &settings);
        assert_eq!(summary.buckets[0]["totals"]["outputTokens"], 5);
    }

    #[test]
    fn reports_a_missing_directory() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Mutex::new(FileCache::new());
        let summary = run(
            &cache,
            &dir.path().join("absent"),
            &settings("UTC", "2026-08-01", "2026-08-01"),
        );
        assert!(summary.buckets.is_empty());
        assert_eq!(summary.sources[0]["status"], "missing");
        assert_eq!(
            summary.sources[0]["message"],
            "No transcript directory on this environment."
        );
    }

    #[test]
    fn deduplicates_a_codex_rollout_that_exists_in_two_places() {
        let dir = tempfile::tempdir().unwrap();
        let rollout = [
            json!({"type":"session_meta","timestamp":"2026-08-01T10:00:00Z",
                "payload":{"type":"session_meta","id":"codex-1"}}),
            json!({"type":"turn_context","timestamp":"2026-08-01T10:00:01Z",
                "payload":{"type":"turn_context","model":"gpt-5.2-codex"}}),
            json!({"type":"event_msg","timestamp":"2026-08-01T10:00:05Z",
                "payload":{"type":"token_count","info":{"last_token_usage":
                    {"input_tokens":100,"output_tokens":9}}}}),
        ]
        .iter()
        .map(|line| format!("{line}\n"))
        .collect::<String>();
        for folder in ["2026/08/01", "archived"] {
            let folder = dir.path().join(folder);
            std::fs::create_dir_all(&folder).unwrap();
            std::fs::write(folder.join("rollout.jsonl"), &rollout).unwrap();
        }
        let cache = Mutex::new(FileCache::new());
        let settings = settings("UTC", "2026-08-01", "2026-08-01");
        let source = Source {
            provider_name: "codex",
            provider: Some(Provider::Codex),
            dir: dir.path().to_path_buf(),
            volume_id: String::new(),
        };
        let scanned = collect(&cache, vec![source], 0);
        let prepared = prepare(&cache, scanned, &settings);
        let summary = aggregate(&cache, prepared, &settings, &RateTable::new(), "host");
        assert_eq!(summary.buckets.len(), 1);
        assert_eq!(summary.buckets[0]["records"], 1);
        assert_eq!(summary.sources[0]["scannedFiles"], 2);
    }
}

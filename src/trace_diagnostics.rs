//! Native server.getTraceDiagnostics. Scan the trace one record at a time in
//! rotation order, preserving the earliest occurrence when ranking ties.
use crate::auth_service::{iso, now};
use indexmap::IndexMap;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, BufRead, BufReader},
    path::Path,
};

const TOP: usize = 10;
const RECENT: usize = 20;
const SLOW_MS: u64 = 1_000;

// The streaming successes in the pinned WsRpcGroup. An interrupted stream's
// lifetime measures how long its subscriber stayed, not request latency.
fn streaming(method: &str) -> bool {
    matches!(
        method,
        "cloud.installRelayClient"
            | "git.runStackedAction"
            | "orchestration.searchThreadStream"
            | "orchestration.subscribeCommandOutput"
            | "orchestration.subscribePromptSuggestion"
            | "orchestration.subscribeShell"
            | "orchestration.subscribeThread"
            | "peerLinks.subscribeThread"
            | "provider.auth.subscribe"
            | "provider.chatgpt.handoff.subscribe"
            | "provider.install.subscribe"
            | "pullRequests.subscribeLinkedThreadRefreshes"
            | "pullRequests.subscribeRefreshes"
            | "scheduledTasks.subscribe"
            | "server.getDatabaseStorage"
            | "server.getStorageCleanupReport"
            | "server.updateServerWithProgress"
            | "subscribeAuthAccess"
            | "subscribeDeviceState"
            | "subscribeDiscoveredLocalServers"
            | "subscribeHtmlPreviewTheme"
            | "subscribePreviewEvents"
            | "subscribeProjectClones"
            | "subscribeResourceTelemetry"
            | "subscribeServerConfig"
            | "subscribeServerLifecycle"
            | "subscribeTerminalMetadata"
            | "subscribeVcsBranch"
            | "subscribeVcsStatus"
            | "subscribeWorktreeSetup"
            | "terminal.attach"
            | "terminal.observe"
            | "workflows.counts"
            | "workflows.subscribe"
    )
}

fn text(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| !s.trim().is_empty())
}

fn timestamp(value: &Value) -> Option<i64> {
    let millis = value.as_str()?.trim().parse::<i128>().ok()? / 1_000_000;
    // Validate before calling iso, which expects an in-range instant.
    time::OffsetDateTime::from_unix_timestamp_nanos(millis * 1_000_000).ok()?;
    millis.try_into().ok()
}

fn option(value: Option<impl serde::Serialize>) -> Value {
    match value {
        Some(value) => json!({"_tag":"Some","value":value}),
        None => json!({"_tag":"None"}),
    }
}

// Equal keys follow existing entries. Avoid constructing the JSON for a
// candidate outside the retained window.
fn retain<K: PartialOrd>(
    items: &mut Vec<(K, Value)>,
    limit: usize,
    key: K,
    make: impl FnOnce() -> Value,
) {
    let i = items.partition_point(|(other, _)| other >= &key);
    if i < limit {
        items.insert(i, (key, make()));
        items.truncate(limit);
    }
}

fn values<K>(items: Vec<(K, Value)>) -> Vec<Value> {
    items.into_iter().map(|(_, value)| value).collect()
}

#[derive(Default)]
struct Summary {
    count: u64,
    failures: u64,
    total: f64,
    max: f64,
}

struct Failure {
    count: u64,
    last: i64,
    trace: String,
    span: String,
}

#[derive(Default)]
struct Diagnostics {
    records: u64,
    invalid: u64,
    failures: u64,
    interrupted: u64,
    slow: u64,
    first: Option<i64>,
    last: Option<i64>,
    levels: BTreeMap<String, u64>,
    by_name: IndexMap<String, Summary>,
    by_cause: IndexMap<(String, String), Failure>,
    slowest: Vec<(f64, Value)>,
    recent: Vec<(i64, Value)>,
    logs: Vec<(i64, Value)>,
}

impl Diagnostics {
    fn add(&mut self, line: &[u8]) -> Option<()> {
        let record: Value = serde_json::from_slice(line).ok()?;
        let name = text(&record["name"])?;
        let trace = text(&record["traceId"])?;
        let span = text(&record["spanId"])?;
        let duration = record["durationMs"].as_f64()?;
        let end = timestamp(&record["endTimeUnixNano"])?;
        if let Some(start) = timestamp(&record["startTimeUnixNano"]) {
            self.first = Some(self.first.map_or(start, |at| at.min(start)));
        }
        self.last = Some(self.last.map_or(end, |at| at.max(end)));

        let exit = &record["exit"];
        let status = &record["status"];
        let attributes = &record["attributes"];
        let failed = exit["_tag"] == "Failure" || status["code"] == "2";
        let interrupted = exit["_tag"] == "Interrupted"
            || attributes["effect.fiber.interrupted"] == true
            || (status["code"] == "1" && status["message"] == "Interrupted");
        self.records += 1;
        self.failures += u64::from(failed);
        self.interrupted += u64::from(interrupted);
        let summary = self.by_name.entry(name.to_owned()).or_default();
        summary.count += 1;
        summary.failures += u64::from(failed);
        summary.total += duration;
        summary.max = summary.max.max(duration);

        let occurrence = || {
            json!({
                "name": name, "durationMs": duration, "endedAt": iso(end), "traceId": trace, "spanId": span
            })
        };
        if !(interrupted && text(&attributes["rpc.method"]).is_some_and(streaming)) {
            self.slow += u64::from(duration >= SLOW_MS as f64);
            retain(&mut self.slowest, TOP, duration, occurrence);
        }
        if failed {
            let cause = if exit["_tag"] == "Failure" {
                text(&exit["cause"])
            } else {
                text(&status["message"])
            }
            .unwrap_or("Failure")
            .trim();
            retain(&mut self.recent, RECENT, end, || {
                let mut item = occurrence();
                item["cause"] = cause.into();
                item
            });
            let failure = self
                .by_cause
                .entry((name.to_owned(), cause.to_owned()))
                .or_insert_with(|| Failure {
                    count: 0,
                    last: end,
                    trace: trace.to_owned(),
                    span: span.to_owned(),
                });
            failure.count += 1;
            if end > failure.last {
                failure.last = end;
                trace.clone_into(&mut failure.trace);
                span.clone_into(&mut failure.span);
            }
        }

        for event in record["events"].as_array().into_iter().flatten() {
            let Some(level) = text(&event["attributes"]["effect.logLevel"]) else {
                continue;
            };
            *self.levels.entry(level.to_owned()).or_default() += 1;
            if matches!(
                level.to_ascii_lowercase().as_str(),
                "warning" | "warn" | "error" | "fatal"
            ) {
                let seen = timestamp(&event["timeUnixNano"]).unwrap_or(end);
                retain(&mut self.logs, RECENT, seen, || {
                    json!({
                        "spanName":name, "level":level,
                        "message":text(&event["name"]).unwrap_or("Log event").trim(),
                        "seenAt":iso(seen), "traceId":trace, "spanId":span
                    })
                });
            }
        }
        Some(())
    }

    fn scan(&mut self, path: &Path) -> io::Result<()> {
        if !path.symlink_metadata()?.is_file() {
            return Err(io::Error::other("Expected a regular trace file"));
        }
        let mut reader = BufReader::new(File::open(path)?);
        let mut line = Vec::new();
        while reader.read_until(b'\n', &mut line)? != 0 {
            if !line.trim_ascii().is_empty() && self.add(&line).is_none() {
                self.invalid += 1;
            }
            line.clear();
        }
        Ok(())
    }

    fn finish(self) -> Value {
        let mut top = Vec::new();
        for (name, s) in self.by_name {
            retain(&mut top, TOP, (s.count, s.max), || {
                json!({
                    "name":name, "count":s.count, "failureCount":s.failures,
                    "totalDurationMs":s.total, "averageDurationMs":s.total / s.count as f64,
                    "maxDurationMs":s.max
                })
            });
        }
        let mut common = Vec::new();
        for ((name, cause), f) in self.by_cause {
            retain(&mut common, TOP, (f.count, f.last), || {
                json!({
                    "name":name, "cause":cause, "count":f.count, "lastSeenAt":iso(f.last),
                    "traceId":f.trace, "spanId":f.span
                })
            });
        }
        json!({
            "recordCount":self.records, "parseErrorCount":self.invalid,
            "firstSpanAt":option(self.first.map(iso)), "lastSpanAt":option(self.last.map(iso)),
            "failureCount":self.failures, "interruptionCount":self.interrupted,
            "slowSpanThresholdMs":SLOW_MS, "slowSpanCount":self.slow,
            "logLevelCounts":self.levels, "topSpansByCount":values(top),
            "slowestSpans":values(self.slowest), "commonFailures":values(common),
            "latestFailures":values(self.recent), "latestWarningAndErrorLogs":values(self.logs)
        })
    }
}

/// Blocking file I/O. Read the oldest backup first and keep good files even
/// if a sibling fails. Absent rotations are normal.
pub(crate) fn read(logs: &Path) -> Value {
    let read_at = iso(now());
    let current = logs.join("server.trace.ndjson");
    let paths: Vec<_> = (1..=10)
        .rev()
        .map(|n| logs.join(format!("server.trace.ndjson.{n}")))
        .chain(std::iter::once(current.clone()))
        .collect();
    let mut data = Diagnostics::default();
    let mut found = false;
    let mut error = None;
    for path in &paths {
        match data.scan(path) {
            Ok(()) => found = true,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                tracing::warn!(path = %path.display(), %e, "failed to read local trace file");
                error.get_or_insert_with(|| {
                    json!({
                        "kind":"trace-file-read-failed",
                        "message":format!("Failed to read local trace file '{}'.", path.display())
                    })
                });
            }
        }
    }
    if !found {
        data = Diagnostics::default();
        error.get_or_insert_with(|| {
            json!({
                "kind":"trace-file-not-found","message":"No local trace files were found."
            })
        });
    }
    let mut result = data.finish();
    result["readAt"] = read_at.into();
    result["traceFilePath"] = current.to_string_lossy().as_ref().into();
    result["scannedFilePaths"] = paths
        .iter()
        .map(|path| Value::from(path.to_string_lossy().as_ref()))
        .collect();
    result["partialFailure"] = option((found && error.is_some()).then_some(true));
    result["error"] = option(error);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn span(name: &str, id: u64) -> Value {
        json!({
            "name":name, "traceId":format!("trace-{id}"),"spanId":id.to_string(),
            "startTimeUnixNano":(id * 1_000_000).to_string(),
            "endTimeUnixNano":((id + 1000) * 1_000_000).to_string(),
            "durationMs":1000,
        })
    }

    #[test]
    fn reads_rotations_and_accounts_for_bad_records_and_logs() {
        let dir = tempfile::tempdir().unwrap();
        let mut old = span("dispatch", 7);
        old["exit"] = json!({"_tag":"Failure","cause":" crash "});
        old["events"] = json!([
            {"name":"note","attributes":{"effect.logLevel":"Info"}},
            {"name":" check ","attributes":{"effect.logLevel":"WARNING"},"timeUnixNano":"999000000"},
            {"name":"bad","attributes":{"effect.logLevel":"Error"}},
            null
        ]);
        fs::write(
            dir.path().join("server.trace.ndjson.10"),
            format!("{old}\r\n \r\nno-json\n{{}}\n"),
        )
        .unwrap();
        let mut newer = span("dispatch", 23);
        newer["status"] = json!({"code":"2","message":"crash"});
        newer["durationMs"] = json!(500);
        let mut invalid = span("other", 20);
        invalid["endTimeUnixNano"] = json!(i128::MAX.to_string());
        fs::write(
            dir.path().join("server.trace.ndjson"),
            format!("{newer}\n{invalid}"),
        )
        .unwrap();

        let result = read(dir.path());
        assert_eq!(result["recordCount"], 2);
        assert_eq!(result["parseErrorCount"], 3);
        assert_eq!(result["failureCount"], 2);
        assert_eq!(result["slowSpanCount"], 1);
        assert_eq!(result["error"], json!({"_tag":"None"}));
        assert_eq!(result["firstSpanAt"], json!({"_tag":"Some","value":iso(7)}));
        assert_eq!(result["lastSpanAt"]["value"], iso(1023));
        assert_eq!(
            result["logLevelCounts"],
            json!({"Info":1,"WARNING":1,"Error":1})
        );
        assert_eq!(result["latestWarningAndErrorLogs"][0]["seenAt"], iso(1007));
        assert_eq!(result["latestWarningAndErrorLogs"][1]["message"], "check");
        assert_eq!(result["commonFailures"][0]["count"], 2);
        assert_eq!(result["commonFailures"][0]["traceId"], "trace-23");
        assert_eq!(result["topSpansByCount"][0]["averageDurationMs"], 750.0);
        assert_eq!(result["slowestSpans"][0]["spanId"], "7");
        assert_eq!(result["latestFailures"][0]["spanId"], "23");
    }

    #[test]
    fn distinguishes_missing_files_unreadable_files_and_partial_success() {
        let dir = tempfile::tempdir().unwrap();
        let missing = read(dir.path());
        assert_eq!(missing["scannedFilePaths"].as_array().unwrap().len(), 11);
        assert_eq!(missing["scannedFilePaths"][10], missing["traceFilePath"]);
        assert_eq!(missing["error"]["value"]["kind"], "trace-file-not-found");
        assert_eq!(missing["partialFailure"]["_tag"], "None");
        fs::create_dir(dir.path().join("server.trace.ndjson.2")).unwrap();
        let bad = read(dir.path());
        assert_eq!(bad["error"]["value"]["kind"], "trace-file-read-failed");
        assert_eq!(bad["partialFailure"]["_tag"], "None");
        fs::write(
            dir.path().join("server.trace.ndjson.1"),
            span("ok", 1).to_string(),
        )
        .unwrap();
        let partial = read(dir.path());
        assert_eq!(
            partial["partialFailure"],
            json!({"_tag":"Some","value":true})
        );
        assert_eq!(partial["error"], bad["error"]);
        assert_eq!(partial["recordCount"], 1);
    }

    #[test]
    fn only_interrupted_streams_are_excluded_from_latency() {
        let mut data = Diagnostics::default();
        let mut item = span("rpc", 1);
        item["attributes"] = json!({"rpc.method":"orchestration.subscribeThread"});
        item["exit"] = json!({"_tag":"Interrupted"});
        data.add(item.to_string().as_bytes()).unwrap();
        item["exit"] = Value::Null;
        item["status"] = json!({"code":"1","message":"Interrupted"});
        data.add(item.to_string().as_bytes()).unwrap();
        item["status"] = Value::Null;
        data.add(item.to_string().as_bytes()).unwrap();
        item["attributes"] =
            json!({"rpc.method":"server.getConfig","effect.fiber.interrupted":true});
        data.add(item.to_string().as_bytes()).unwrap();
        let result = data.finish();
        assert_eq!(result["recordCount"], 4);
        assert_eq!(result["interruptionCount"], 3);
        assert_eq!(result["slowSpanCount"], 2);
        assert_eq!(result["slowestSpans"].as_array().unwrap().len(), 2);
        assert_eq!(result["topSpansByCount"][0]["count"], 4);
    }

    #[test]
    fn bounded_results_preserve_input_order_on_ties() {
        let mut data = Diagnostics::default();
        for id in 0..25 {
            let mut item = span(&format!("name-{id}"), id);
            item["status"] = json!({"code":"2"});
            item["events"] = json!([{"attributes":{"effect.logLevel":"fatal"}}]);
            data.add(item.to_string().as_bytes()).unwrap();
        }
        let result = data.finish();
        for key in ["topSpansByCount", "slowestSpans"] {
            assert_eq!(result[key].as_array().unwrap().len(), 10);
            assert_eq!(result[key][9]["name"], "name-9");
        }
        assert_eq!(result["commonFailures"].as_array().unwrap().len(), 10);
        assert_eq!(result["commonFailures"][0]["cause"], "Failure");
        assert_eq!(result["commonFailures"][0]["spanId"], "24");
        for key in ["latestFailures", "latestWarningAndErrorLogs"] {
            assert_eq!(result[key].as_array().unwrap().len(), 20);
            assert_eq!(result[key][19]["spanId"], "5");
        }
    }
}

//! One sampler for the native server and its descendants. Only process names,
//! never command arguments or environment variables, leave this module.
mod history;
mod signal;

use crate::auth_service::{iso, now};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};

const INTERVAL_MS: u64 = 5000;
pub(crate) const PERIOD: Duration = Duration::from_millis(INTERVAL_MS);
type Key = (u32, u64);

#[derive(Clone, Debug)]
struct Row {
    key: Key,
    parent: u32,
    depth: u32,
    children: Vec<u32>,
    category: &'static str,
    name: Arc<str>,
    status: String,
    cpu: f64,
    cpu_ms: u64,
    rss: u64,
    peak: u64,
    virtual_bytes: u64,
    read: u64,
    written: u64,
    read_delta: u64,
    write_delta: u64,
    runtime: u64,
    first: i64,
}

struct Sample {
    at: i64,
    interval: u64,
    rows: BTreeMap<Key, Row>,
    elapsed_us: u64,
    scanned: usize,
    starts: usize,
    exits: usize,
    error: Option<String>,
}

#[derive(Default)]
struct Monitor {
    system: System,
    history: VecDeque<Sample>,
    retained: usize,
    last: Option<Instant>,
}

#[derive(Default, Clone)]
pub(crate) struct Telemetry(Arc<Mutex<Monitor>>);

fn collect(system: &mut System) -> BTreeMap<u32, (u32, Vec<u32>)> {
    system.refresh_processes_specifics(
        ProcessesToUpdate::All,
        true,
        ProcessRefreshKind::nothing()
            .without_tasks()
            .with_memory()
            .with_cpu()
            .with_disk_usage(),
    );
    let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
    for (pid, process) in system.processes() {
        if let Some(parent) = process.parent() {
            children
                .entry(parent.as_u32())
                .or_default()
                .push(pid.as_u32());
        }
    }
    let mut tree = BTreeMap::new();
    let mut queue = vec![(std::process::id(), 0)];
    while let Some((pid, depth)) = queue.pop() {
        if tree.contains_key(&pid) {
            continue;
        }
        let mut next = children.remove(&pid).unwrap_or_default();
        next.sort_unstable();
        queue.extend(next.iter().map(|child| (*child, depth + 1)));
        tree.insert(pid, (depth, next));
    }
    tree
}

impl Monitor {
    fn sample(&mut self, providers: &HashSet<u32>, force: bool) {
        let started = Instant::now();
        if !force
            && self
                .last
                .is_some_and(|last| last.elapsed() < Duration::from_millis(INTERVAL_MS - 100))
        {
            return;
        }
        let interval = self
            .last
            .map_or(0, |last| started.duration_since(last).as_millis() as u64);
        self.last = Some(started);
        let previous = self.history.back();
        let tree = collect(&mut self.system);
        let at = now();
        let mut rows = BTreeMap::new();
        let mut starts = 0;
        for (pid, (depth, children)) in tree {
            let Some(process) = self.system.process(Pid::from_u32(pid)) else {
                continue;
            };
            let key = (pid, process.start_time().saturating_mul(1000));
            let old = previous.and_then(|s| s.rows.get(&key));
            let io = process.disk_usage();
            let rss = process.memory();
            let category = if depth == 0 {
                "server"
            } else if providers.contains(&pid) {
                "provider-root"
            } else {
                "server-child"
            };
            let name = process.name().to_string_lossy();
            let name = if name.trim().is_empty() {
                "unknown"
            } else {
                name.trim()
            };
            if old.is_none() {
                starts += 1;
            }
            rows.insert(
                key,
                Row {
                    key,
                    depth,
                    children,
                    category,
                    parent: process.parent().map_or(0, |p| p.as_u32()),
                    name: old
                        .filter(|r| &*r.name == name)
                        .map_or_else(|| Arc::from(name), |r| r.name.clone()),
                    status: process.status().to_string(),
                    cpu: f64::from(process.cpu_usage().max(0.0)),
                    cpu_ms: process.accumulated_cpu_time(),
                    rss,
                    peak: old.map_or(rss, |r| r.peak.max(rss)),
                    virtual_bytes: process.virtual_memory(),
                    read: io.total_read_bytes,
                    written: io.total_written_bytes,
                    read_delta: old.map_or(0, |r| io.total_read_bytes.saturating_sub(r.read)),
                    write_delta: old
                        .map_or(0, |r| io.total_written_bytes.saturating_sub(r.written)),
                    runtime: process.run_time().saturating_mul(1000),
                    first: old.map_or(at, |r| r.first),
                },
            );
        }
        let error = (!rows.values().any(|r| r.depth == 0))
            .then(|| "Could not sample the server process.".to_owned());
        if error.is_some() {
            rows.clear();
        }
        let exits = previous.map_or(0, |s| {
            s.rows.keys().filter(|k| !rows.contains_key(*k)).count()
        });
        self.retained += rows.len();
        self.history.push_back(Sample {
            at,
            interval,
            rows,
            elapsed_us: started.elapsed().as_micros() as u64,
            scanned: self.system.processes().len(),
            starts,
            exits,
            error,
        });
        // Bound both dense trees and long-lived idle servers.
        while self.history.len() > 1
            && (self.retained > 50_000
                || self.history.len() > 720
                || self.history[0].at < at - 3_600_000)
        {
            self.retained -= self.history.pop_front().unwrap().rows.len();
        }
    }
}

impl Telemetry {
    pub(crate) async fn query(
        state: &crate::AppState,
        method: &str,
        params: &Value,
    ) -> Result<Value, String> {
        let telemetry = state.process_telemetry.clone();
        let providers = state.local.provider_pids().into_keys().collect();
        let method = method.to_owned();
        let params = params.clone();
        tokio::task::spawn_blocking(move || {
            if method == "server.signalProcess" {
                return signal::send(&params);
            }
            let mut monitor = telemetry.0.lock().unwrap_or_else(|e| e.into_inner());
            let retry = method == "server.retryResourceTelemetry";
            monitor.sample(&providers, retry);
            let latest = monitor.history.back().unwrap();
            match method.as_str() {
                "sample" => Value::Null,
                "server.getProcessDiagnostics" => latest.diagnostics(),
                "server.getResourceTelemetryHistory" | "server.getProcessResourceHistory" => {
                    monitor.history_result(&params, method == "server.getProcessResourceHistory")
                }
                "server.retryResourceTelemetry" => {
                    json!({"accepted":true,"snapshot":latest.snapshot()})
                }
                _ => latest.snapshot(),
            }
        })
        .await
        .map_err(|e| e.to_string())
    }
    pub(crate) async fn run(state: std::sync::Weak<crate::AppState>) {
        let mut timer = tokio::time::interval(Duration::from_millis(INTERVAL_MS));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            let Some(state) = state.upgrade() else { break };
            if let Err(error) = Self::query(&state, "sample", &Value::Null).await {
                tracing::warn!(%error,"process sampling failed");
            }
        }
    }
}

fn none() -> Value {
    json!({"_tag":"None"})
}
fn some(value: impl serde::Serialize) -> Value {
    json!({"_tag":"Some","value":value})
}
fn io_semantics() -> &'static str {
    if cfg!(target_os = "linux") {
        "storage"
    } else if cfg!(windows) {
        "all-io"
    } else if cfg!(target_os = "macos") {
        "logical"
    } else {
        "unavailable"
    }
}
fn elapsed(ms: u64) -> String {
    let seconds = ms / 1000;
    let (h, m, s) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    if h == 0 {
        format!("{m}:{s:02}")
    } else {
        format!("{h}:{m:02}:{s:02}")
    }
}

impl Sample {
    fn health(&self) -> Value {
        let error = self.error.as_ref().map_or_else(none, some);
        json!({
            "native":{"status":if self.error.is_some() {"degraded"} else {"healthy"},"lastSampleAt":if self.error.is_none(){some(iso(self.at))}else{none()},"lastError":error},
            "desktop":{"status":"unavailable","lastSampleAt":none(),"lastError":none()},
            "sidecarVersion":none(),"sidecarPid":none(),"restartCount":0,
            "collectionDurationMicros":self.elapsed_us,"scannedProcessCount":self.scanned,
            "retainedProcessCount":self.rows.len(),"inaccessibleProcessCount":usize::from(self.error.is_some())
        })
    }

    fn diagnostics(&self) -> Value {
        let mut processes = Vec::new();
        let mut rss = 0;
        let mut cpu = 0.0;
        for r in self.rows.values().filter(|r| r.depth > 0) {
            rss += r.rss;
            cpu += r.cpu;
            processes.push(
                json!({"pid":r.key.0,"startTimeMs":r.key.1,"ppid":r.parent,"pgid":none(),
                "status":r.status,"cpuPercent":r.cpu,"rssBytes":r.rss,"elapsed":elapsed(r.runtime),
                "command":&*r.name,"depth":r.depth-1,"childPids":r.children}),
            );
        }
        json!({"serverPid":std::process::id(),"readAt":iso(self.at),"processCount":processes.len(),
            "totalRssBytes":rss,"totalCpuPercent":cpu,"processes":processes,
            "error":self.error.as_ref().map_or_else(none,|e|some(json!({"message":e})))})
    }

    fn snapshot(&self) -> Value {
        let read_at = iso(self.at);
        let rate = |bytes: u64| {
            if self.interval == 0 {
                0.0
            } else {
                bytes as f64 * 1000.0 / self.interval as f64
            }
        };
        let processes:Vec<_>=self.rows.values().map(|r|json!({
            "identity":{"pid":r.key.0,"startTimeMs":r.key.1},"ppid":r.parent,"childPids":r.children,
            "depth":r.depth,"name":&*r.name,"command":&*r.name,"category":r.category,"status":r.status,
            "cpuPercent":r.cpu,"cpuTimeMs":r.cpu_ms,"residentBytes":r.rss,"peakResidentBytes":r.peak,
            "virtualBytes":r.virtual_bytes,"ioReadBytes":r.read,"ioWriteBytes":r.written,
            "ioReadBytesPerSecond":rate(r.read_delta),"ioWriteBytesPerSecond":rate(r.write_delta),
            "ioSemantics":io_semantics(),"runTimeMs":r.runtime,"firstSeenAt":iso(r.first),"lastSeenAt":read_at
        })).collect();
        let group = |rows: Vec<&Row>, starts: usize, exits: usize| {
            let sum = |f: fn(&Row) -> u64| rows.iter().map(|r| f(r)).sum::<u64>();
            json!({"processCount":rows.len(),"currentCpuPercent":rows.iter().map(|r|r.cpu).sum::<f64>(),
              "cpuTimeMs":sum(|r|r.cpu_ms),"currentRssBytes":sum(|r|r.rss),"peakRssBytes":sum(|r|r.peak),
              "ioReadBytes":sum(|r|r.read),"ioWriteBytes":sum(|r|r.written),
              "ioReadBytesPerSecond":rate(sum(|r|r.read_delta)),"ioWriteBytesPerSecond":rate(sum(|r|r.write_delta)),
              "processStarts":starts,"processExits":exits})
        };
        let server = group(self.rows.values().collect(), self.starts, self.exits);
        let empty = group(vec![], 0, 0);
        json!({"readAt":read_at,"sampleIntervalMs":INTERVAL_MS,"processes":processes,
            "groups":{"backend":server,"allT3":server,"monitor":empty,"electron":empty},
            "health":self.health(),"attribution":{"readAt":read_at,"entries":[]},"speedLimitPercent":none(),
            "power":{"source":"unknown","idle":"unknown","idleSeconds":null,"locked":"unknown","suspended":false,
              "onBattery":"unknown","lowPowerMode":"unknown","thermalState":"unknown","stale":true,"updatedAt":read_at}})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sampling_is_shared_and_retry_refreshes_a_degraded_snapshot() {
        let mut monitor = Monitor::default();
        let providers = HashSet::new();
        monitor.sample(&providers, false);
        monitor.sample(&providers, false);
        assert_eq!(monitor.history.len(), 1);
        let first = monitor.history.back_mut().unwrap();
        assert!(first
            .rows
            .values()
            .any(|row| row.key.0 == std::process::id()));
        assert_eq!(first.snapshot()["health"]["native"]["status"], "healthy");
        first.error = Some("unavailable".into());
        assert_eq!(first.diagnostics()["error"]["_tag"], "Some");
        assert_eq!(first.snapshot()["health"]["native"]["status"], "degraded");
        monitor.sample(&providers, true);
        assert_eq!(monitor.history.len(), 2);
        assert_eq!(
            monitor.history.back().unwrap().diagnostics()["error"]["_tag"],
            "None"
        );
    }

    #[test]
    fn history_uses_observed_samples_and_respects_the_window() {
        let mut monitor = Monitor::default();
        let at = now();
        for (i, cpu) in [99.0, 20.0, 50.0].into_iter().enumerate() {
            monitor.sample(&HashSet::new(), true);
            let sample = monitor.history.back_mut().unwrap();
            sample.at = at - ((2 - i) as i64) * 5000;
            sample.interval = 5000;
            sample.rows.retain(|_, r| r.depth == 0);
            let row = sample.rows.values_mut().next().unwrap();
            row.cpu = cpu;
            row.read_delta = 7;
            row.rss = 1024;
        }
        let input = json!({"windowMs":9000,"bucketMs":9000});
        let v = monitor.history_result(&input, false);
        assert_eq!(v["retainedSampleCount"], 2);
        assert_eq!(v["buckets"][0]["avgCpuPercent"], 35.0);
        assert_eq!(v["buckets"][0]["ioReadBytes"], 14);
        assert_eq!(v["topProcesses"][0]["maxCpuPercent"], 50.0);
        let legacy = monitor.history_result(&input, true);
        assert_eq!(legacy["topProcesses"][0]["isServerRoot"], true);
        assert_eq!(legacy["error"]["_tag"], "None");
        assert_eq!(legacy["topProcesses"][0]["sampleCount"], 2);
    }
}

//! Native host resources for the draft scheduler, MCP and opt-in sidebar warnings.
//! One cache per server, sampled only on demand. Pressure is a measure of
//! contention, not simply utilization (T3 Code 0.1.15 HostResources.ts).
mod probe;

use crate::AppState;
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};

const INTERVAL: Duration = Duration::from_secs(5);
const MAX_GAP: Duration = Duration::from_secs(30);

type AgentIdentity = (String, Option<String>);
pub(crate) type ProviderPids = HashMap<u32, AgentIdentity>;
pub(crate) type Agent = Arc<AgentIdentity>;

/// A weak entry lives at most as long as the CLI handle. Shared app-servers
/// have no single owning thread. Never attribute a process by its name.
#[derive(Default)]
pub(crate) struct AgentRegistry(Mutex<HashMap<u32, Weak<AgentIdentity>>>);

impl AgentRegistry {
    pub(crate) fn track(&self, pid: u32, driver: &str, thread: Option<&str>) -> Agent {
        let entry = Arc::new((driver.to_owned(), thread.map(str::to_owned)));
        let mut registry = self.0.lock().unwrap_or_else(|e| e.into_inner());
        registry.retain(|_, entry| entry.strong_count() > 0);
        registry.insert(pid, Arc::downgrade(&entry));
        entry
    }

    pub(crate) fn live(&self) -> ProviderPids {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(|(&pid, agent)| Some((pid, (*agent.upgrade()?).clone())))
            .collect()
    }
}

#[derive(Clone, Copy, Default, Debug, Eq, PartialEq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
enum Level {
    #[default]
    None,
    Elevated,
    Severe,
}
use Level::{Elevated, Severe};

impl Level {
    fn grade(self, value: f64, elevated: f64, severe: f64) -> Self {
        let holds = |level, threshold| {
            value
                >= if self >= level {
                    threshold * 0.4
                } else {
                    threshold
                }
        };
        if holds(Severe, severe) {
            Severe
        } else if holds(Elevated, elevated) {
            Elevated
        } else {
            Self::None
        }
    }

    fn disk(self, free: u64, total: u64) -> Self {
        const GIB: f64 = (1 << 30) as f64;
        let below = |level, limit| (free as f64) < if self >= level { limit * 1.25 } else { limit };
        if below(Severe, (5. * GIB).min(total as f64 * 0.05)) {
            Severe
        } else if below(Elevated, (20. * GIB).min(total as f64 * 0.15)) {
            Elevated
        } else {
            Self::None
        }
    }
}

#[derive(Clone, Default)]
struct Reading {
    sampled_at: i64,
    cpu: Option<f64>,
    count: usize,
    available: u64,
    total: u64,
    disk: Option<(u64, u64)>,
    memory_some: Option<f64>,
    memory_full: Option<f64>,
    darwin_memory: Option<u32>,
    cpu_some: Option<f64>,
    load_per_cpu: Option<f64>,
    io_full: Option<f64>,
    agents: Vec<AgentUsage>,
}

#[derive(Clone)]
struct AgentUsage {
    name: String,
    thread: Option<String>,
    memory: u64,
    cores: Option<f64>,
}

fn coarse(bytes: u64) -> u64 {
    let step = 1_u64 << bytes.checked_ilog2().unwrap_or(0).saturating_sub(3).max(20);
    bytes.div_ceil(step).saturating_mul(step)
}

impl Reading {
    fn memory_pressure(&self, previous: Level) -> Option<Level> {
        [
            self.memory_some
                .map(|v| previous.grade(v, 10., f64::INFINITY)),
            self.memory_full.map(|v| previous.grade(v, 2., 10.)),
            self.darwin_memory.map(|level| match level {
                4.. => Severe,
                2.. => Elevated,
                _ => Level::None,
            }),
        ]
        .into_iter()
        .flatten()
        .max()
    }

    fn cpu_pressure(&self, previous: Level) -> Option<Level> {
        let level = if let Some(value) = self.cpu_some {
            previous.grade(value, 25., 60.)
        } else {
            self.cpu?;
            previous.grade(self.load_per_cpu?, 1.5, 3.)
        };
        let busy = |at| {
            self.cpu
                .is_none_or(|used| used > if previous >= at { 0.75 } else { 0.9 })
        };
        Some(if level == Severe && busy(Severe) {
            Severe
        } else if level >= Elevated && busy(Elevated) {
            Elevated
        } else {
            Level::None
        })
    }

    fn heaviest(&self, memory: Level, cpu: Level) -> Vec<Value> {
        if memory.max(cpu) == Level::None {
            return vec![];
        }
        let size = |agent: &AgentUsage| {
            if cpu > memory {
                agent.cores.unwrap_or_default()
            } else {
                agent.memory as f64
            }
        };
        let mut agents: Vec<_> = self
            .agents
            .iter()
            .filter(|agent| size(agent) > 0.)
            .collect();
        agents.sort_by(|a, b| size(b).total_cmp(&size(a)));
        agents.into_iter().take(3).map(|agent| {
            let cores = agent.cores.map(|n| if n <= 0. { 0. } else if n < 2. { (n*2.).round().max(1.)/2. } else { n.round() });
            json!({"threadId":agent.thread,"agent":agent.name,"memoryBytes":coarse(agent.memory),"cpuCores":cores})
        }).collect()
    }
}

#[derive(Clone, Copy, Default)]
struct Signal {
    level: Level,
    since: Option<i64>,
    missed: u8,
}

impl Signal {
    fn update(&mut self, now: i64, level: Option<Level>) {
        if let Some(level) = level {
            self.level = level;
            self.missed = 0;
        } else {
            self.missed = self.missed.saturating_add(1);
            // v0.1.15 has no "unknown" pressure enum. Keep the last warning
            // for brief outages, then expire it after six missed samples.
            if self.missed >= 6 {
                self.level = Level::None;
            }
        }
        if self.level == Severe {
            self.since.get_or_insert(now);
        } else {
            self.since = None;
        }
    }
}

#[derive(Default, Clone)]
struct Pressure {
    cpu: Signal,
    memory: Signal,
    io: Signal,
    disk: Signal,
}

impl Pressure {
    fn update(&mut self, sample: &Reading) {
        let now = sample.sampled_at;
        self.cpu.update(now, sample.cpu_pressure(self.cpu.level));
        self.memory
            .update(now, sample.memory_pressure(self.memory.level));
        self.io.update(
            now,
            sample.io_full.map(|v| self.io.level.grade(v, 10., 30.)),
        );
        self.disk.update(
            now,
            sample
                .disk
                .map(|(free, total)| self.disk.level.disk(free, total)),
        );
    }

    fn levels(&self) -> Value {
        json!({"memory": self.memory.level,"cpu":self.cpu.level,"io":self.io.level,"disk":self.disk.level})
    }
}

#[derive(Default)]
pub(crate) struct Sample {
    reading: Reading,
    pressure: Pressure,
}

impl Sample {
    pub(crate) fn resources(&self) -> Value {
        let r = &self.reading;
        json!({"sampledAt":r.sampled_at,"cpuUtilization":r.cpu,"cpuCount":r.count,
            "availableMemoryBytes":r.available,"totalMemoryBytes":r.total,
            "diskFreeBytes":r.disk.map(|d|d.0),"diskTotalBytes":r.disk.map(|d|d.1)})
    }

    pub(crate) fn machine(&self) -> Value {
        let r = &self.reading;
        let gb = |bytes: u64| {
            let tenths = (bytes as f64 / 1e8).round() as u64;
            if tenths.is_multiple_of(10) {
                json!(tenths / 10)
            } else {
                json!(tenths as f64 / 10.)
            }
        };
        json!({"pressure":self.pressure.levels(),"cpuCount":r.count,
            "cpuUsedPercent":r.cpu.map(|cpu|(cpu*100.).round() as u64),
            "memoryAvailableGb":gb(r.available),"memoryTotalGb":gb(r.total),
            "diskFreeGb":r.disk.map(|d|gb(d.0))})
    }

    fn sidebar(&self) -> Value {
        let p = &self.pressure;
        let mut result = p.levels();
        let mut since = json!({});
        for (key, signal) in [
            ("cpu", p.cpu),
            ("memory", p.memory),
            ("disk", p.disk),
            ("io", p.io),
        ] {
            if let Some(start) = signal.since {
                since[key] = json!(start);
            }
        }
        result["severeSince"] = since;
        result["diskFreeBytes"] = json!(self
            .reading
            .disk
            .filter(|_| p.disk.level != Level::None)
            .map(|d| coarse(d.0)));
        result["heaviestAgents"] = json!(self.reading.heaviest(p.memory.level, p.cpu.level));
        result
    }
}

#[derive(Default)]
pub(crate) struct HostResources {
    cache: tokio::sync::Mutex<Option<(Instant, Arc<Sample>)>>,
    disk_probe: Arc<tokio::sync::Mutex<()>>,
}

impl HostResources {
    pub(crate) async fn read(&self, state: &AppState) -> Arc<Sample> {
        let mut cache = self.cache.lock().await;
        let mut pressure = Pressure::default();
        if let Some((at, sample)) = &*cache {
            if at.elapsed() < INTERVAL {
                return sample.clone();
            }
            if at.elapsed() <= MAX_GAP {
                pressure = sample.pressure.clone();
            }
        }
        let storage = [state.paths.base_dir.clone(), state.paths.worktrees.clone()];
        let agents = state.local.provider_pids();
        let mut reading = probe::read(
            agents,
            storage,
            self.disk_probe.clone(),
            pressure.disk.level,
        )
        .await;
        reading.sampled_at = crate::auth_service::now();
        pressure.update(&reading);
        let sample = Arc::new(Sample { reading, pressure });
        *cache = Some((Instant::now(), sample.clone()));
        sample
    }
}

pub(crate) struct PressureSubscription {
    due: tokio::time::Instant,
    last: Option<Value>,
}

pub(crate) async fn pressure_due(subscription: &Option<PressureSubscription>) {
    match subscription {
        Some(subscription) => tokio::time::sleep_until(subscription.due).await,
        None => std::future::pending().await,
    }
}

impl PressureSubscription {
    pub(crate) fn open(options: &Value) -> Option<Self> {
        (options["hostPressure"] == true).then(|| Self {
            due: tokio::time::Instant::now(),
            last: None,
        })
    }

    pub(crate) fn update(&mut self, sample: &Sample) -> Option<Value> {
        self.due = tokio::time::Instant::now() + INTERVAL;
        let payload = sample.sidebar();
        if self.last.as_ref() == Some(&payload) {
            return None;
        }
        self.last = Some(payload.clone());
        Some(json!({"version":1,"type":"hostPressureUpdated","payload":payload}))
    }
}

#[cfg(test)]
mod tests;

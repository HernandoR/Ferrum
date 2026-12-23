//! Linux PSI measures CPU, memory and I/O stalls. macOS supplies kernel
//! memory pressure and load average. Windows supplies utilization, not
//! queue pressure. All platforms sample available memory and storage.
use super::{AgentUsage, Level, ProviderPids, Reading};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};

pub(super) async fn read(
    agents: ProviderPids,
    storage: [PathBuf; 2],
    disk_probe: Arc<tokio::sync::Mutex<()>>,
    previous: Level,
) -> Reading {
    let host = tokio::task::spawn_blocking(move || sample_host(agents));
    // Keep a stalled filesystem off the executor and bound the number of
    // uninterruptible probes. A timeout affects only disk readings.
    let space = async move {
        let guard = disk_probe.try_lock_owned().ok()?;
        let task = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            storage
                .iter()
                .filter_map(|dir| disk(dir))
                .filter(|(_, total)| *total > 0)
                .max_by_key(|&(free, total)| (previous.disk(free, total), std::cmp::Reverse(free)))
        });
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .ok()?
            .ok()?
    };
    let (host, disk) = tokio::join!(host, space);
    let mut sample = host.unwrap_or_default();
    sample.disk = disk;
    sample
}

#[cfg(unix)]
fn disk(dir: &Path) -> Option<(u64, u64)> {
    let stat = rustix::fs::statvfs(dir).ok()?;
    Some((
        stat.f_bavail.checked_mul(stat.f_frsize)?,
        stat.f_blocks.checked_mul(stat.f_frsize)?,
    ))
}

#[cfg(windows)]
fn disk(dir: &Path) -> Option<(u64, u64)> {
    let disks = sysinfo::Disks::new_with_refreshed_list();
    let disk = disks
        .list()
        .iter()
        .filter(|d| dir.starts_with(d.mount_point()))
        .max_by_key(|d| d.mount_point().as_os_str().len())?;
    Some((disk.available_space(), disk.total_space()))
}

#[cfg(any(target_os = "linux", test))]
fn psi(text: &str, kind: &str, window: &str) -> Option<f64> {
    let mut values = text
        .lines()
        .map(str::split_whitespace)
        .find(|line| line.clone().next() == Some(kind))?;
    values.find_map(|field| {
        let (key, value) = field.split_once('=')?;
        let value = value.parse::<f64>().ok()?;
        (key == window && (0.0..=100.0).contains(&value)).then_some(value)
    })
}

#[cfg(target_os = "macos")]
fn memory_level() -> Option<u32> {
    let mut value = 0_u32;
    let mut size = std::mem::size_of_val(&value);
    // SAFETY: the NUL-terminated sysctl name is static, output matches the
    // supplied capacity and no new value is passed to the kernel.
    let rc = unsafe {
        libc::sysctlbyname(
            c"kern.memorystatus_vm_pressure_level".as_ptr(),
            std::ptr::addr_of_mut!(value).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    (rc == 0 && size == std::mem::size_of_val(&value)).then_some(value)
}

fn sample_host(agents: ProviderPids) -> Reading {
    let mut system = System::new();
    let pids: Vec<_> = agents.keys().copied().map(Pid::from_u32).collect();
    let refresh = |system: &mut System| {
        system.refresh_cpu_usage();
        if !pids.is_empty() {
            system.refresh_processes_specifics(
                ProcessesToUpdate::Some(&pids),
                true,
                ProcessRefreshKind::nothing()
                    .with_cpu()
                    .with_memory()
                    .without_tasks(),
            );
        }
    };
    refresh(&mut system);
    #[cfg(target_os = "linux")]
    let cgroup = Cgroup::read();
    std::thread::sleep(sysinfo::MINIMUM_CPU_UPDATE_INTERVAL.max(Duration::from_millis(200)));
    refresh(&mut system);
    system.refresh_memory();
    let mut result = Reading {
        count: std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(system.cpus().len()),
        available: system.available_memory().min(system.total_memory()),
        total: system.total_memory(),
        ..Default::default()
    };
    let utilization = f64::from(system.global_cpu_usage()) / 100.;
    if !system.cpus().is_empty() && (0.0..=1.0).contains(&utilization) {
        result.cpu = Some(utilization);
    }
    let parent = Pid::from_u32(std::process::id());
    for (pid, (name, thread)) in agents {
        if let Some(process) = system
            .process(Pid::from_u32(pid))
            .filter(|p| p.parent() == Some(parent))
        {
            let cores = f64::from(process.cpu_usage()) / 100.;
            result.agents.push(AgentUsage {
                name,
                thread,
                memory: process.memory(),
                cores: cores.is_finite().then_some(cores),
            });
        }
    }
    #[cfg(target_os = "linux")]
    {
        let read = |path| std::fs::read_to_string(path).unwrap_or_default();
        let memory = read("/proc/pressure/memory");
        result.memory_some = psi(&memory, "some", "avg10");
        result.memory_full = psi(&memory, "full", "avg10");
        result.cpu_some = psi(&read("/proc/pressure/cpu"), "some", "avg60");
        result.io_full = psi(&read("/proc/pressure/io"), "full", "avg60");
        if let Some(cgroup) = cgroup {
            cgroup.apply(&mut result);
        }
    }
    #[cfg(target_os = "macos")]
    {
        result.darwin_memory = memory_level();
    }
    #[cfg(unix)]
    if result.cpu_some.is_none() && result.count > 0 {
        result.load_per_cpu = Some(System::load_average().one / result.count as f64);
    }
    result
}

#[cfg(target_os = "linux")]
struct Cgroup {
    path: PathBuf,
    before: Option<u64>,
    start: std::time::Instant,
}

#[cfg(target_os = "linux")]
impl Cgroup {
    fn read() -> Option<Self> {
        let text = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let relative = Path::new(text.lines().find_map(|line| line.strip_prefix("0::/"))?);
        if relative
            .components()
            .any(|c| !matches!(c, std::path::Component::Normal(_)))
        {
            return None;
        }
        let path = Path::new("/sys/fs/cgroup").join(relative);
        Some(Self {
            before: Self::stat(&path, "cpu.stat", "usage_usec"),
            path,
            start: std::time::Instant::now(),
        })
    }

    fn stat(path: &Path, file: &str, name: &str) -> Option<u64> {
        std::fs::read_to_string(path.join(file))
            .ok()?
            .lines()
            .find_map(|line| {
                let (key, value) = line.split_once(' ')?;
                (key == name).then(|| value.parse().ok()).flatten()
            })
    }

    fn apply(&self, result: &mut Reading) {
        let read = |file: &str| {
            std::fs::read_to_string(self.path.join(file))
                .ok()?
                .trim()
                .parse::<u64>()
                .ok()
        };
        if let (Some(max), Some(current)) = (read("memory.max"), read("memory.current")) {
            let cache = Self::stat(&self.path, "memory.stat", "inactive_file").unwrap_or_default();
            result.total = result.total.min(max);
            result.available = result
                .available
                .min(max.saturating_sub(current.saturating_sub(cache)))
                .min(result.total);
        }
        let Some(max) = std::fs::read_to_string(self.path.join("cpu.max")).ok() else {
            return;
        };
        let mut parts = max.split_whitespace().map(|s| s.parse::<u64>());
        let (Some(Ok(quota)), Some(Ok(period))) = (parts.next(), parts.next()) else {
            return;
        };
        if quota == 0 || period == 0 || result.count == 0 {
            return;
        }
        let capacity = (quota as f64 / period as f64).min(result.count as f64);
        let host_idle = result.cpu.map(|used| (1. - used) * result.count as f64);
        result.count = (capacity as usize).max(1);
        let used = Self::stat(&self.path, "cpu.stat", "usage_usec")
            .zip(self.before)
            .and_then(|(end, start)| end.checked_sub(start));
        let group_idle = used
            .map(|usage| capacity - usage as f64 / self.start.elapsed().as_micros().max(1) as f64);
        result.cpu = group_idle
            .into_iter()
            .chain(host_idle)
            .reduce(f64::min)
            .map(|idle| (1. - idle / capacity).clamp(0., 1.));
    }
}

#[cfg(test)]
#[test]
fn reads_the_correct_psi_row_and_window() {
    let text = "some avg10=9.02 avg60=48.10 avg300=29.11 total=999\nfull avg10=1.20 avg60=10.50 avg300=0.22 total=42";
    assert_eq!(psi(text, "full", "avg60"), Some(10.50));
    assert_eq!(psi(text, "some", "avg10"), Some(9.02));
    assert_eq!(psi("full avg60=NaN", "full", "avg60"), None);
    assert_eq!(psi("some avg10=12", "full", "avg10"), None);
}

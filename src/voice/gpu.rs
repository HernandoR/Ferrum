use serde_json::{json, Value};
use std::{
    future::Future,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::{sync::OnceCell, time::timeout};

#[derive(Default)]
pub(super) struct Devices {
    devices: OnceCell<Vec<Value>>,
    retry_at: Mutex<Option<Instant>>,
}

impl Devices {
    pub(super) async fn list(&self) -> Vec<Value> {
        // The native speech package ships a CPU-only build on Intel Macs.
        if cfg!(all(target_os = "macos", not(target_arch = "aarch64"))) {
            return Vec::new();
        }
        self.load(discover(), Duration::from_secs(10)).await
    }

    // Share an in-flight probe and cache even a successful empty result. A failed
    // or timed-out probe leaves the cell uninitialized for a retry in one minute.
    async fn load(
        &self,
        probe: impl Future<Output = Option<Vec<Value>>>,
        limit: Duration,
    ) -> Vec<Value> {
        self.devices
            .get_or_try_init(|| async {
                let retry_at = *self.retry_at.lock().unwrap_or_else(|e| e.into_inner());
                if retry_at.is_some_and(|at| at > Instant::now()) {
                    return Err(());
                }
                timeout(limit, probe).await.ok().flatten().ok_or_else(|| {
                    *self.retry_at.lock().unwrap_or_else(|e| e.into_inner()) =
                        Some(Instant::now() + Duration::from_secs(60));
                })
            })
            .await
            .cloned()
            .unwrap_or_default()
    }
}

#[cfg(target_os = "macos")]
async fn discover() -> Option<Vec<Value>> {
    // Query Metal directly, without targeting any apps or sending Apple events.
    // Display adapters reported by system_profiler need not be Metal devices.
    const SCRIPT: &str = r#"
        ObjC.import("Metal");
        const devices = $.MTLCopyAllDevices();
        JSON.stringify(Array.from({length: devices.count},
            (_, i) => ObjC.unwrap(devices.objectAtIndex(i).name)))
    "#;
    let output = tokio::process::Command::new("/usr/bin/osascript")
        .env_clear()
        .args(["-l", "JavaScript", "-e", SCRIPT])
        .kill_on_drop(true)
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    parse_devices(&output.stdout)
}

#[cfg(not(target_os = "macos"))]
async fn discover() -> Option<Vec<Value>> {
    let output = crate::login_shell::tokio_command("nvidia-smi")
        .args(["--query-gpu=name,pci.bus_id", "--format=csv,noheader"])
        .kill_on_drop(true)
        .output()
        .await
        .ok()?;
    output
        .status
        .success()
        .then(|| parse_nvidia_devices(&output.stdout))
}

#[cfg(any(not(target_os = "macos"), test))]
fn parse_nvidia_devices(bytes: &[u8]) -> Vec<Value> {
    String::from_utf8_lossy(bytes)
        .lines()
        .filter_map(|line| {
            let (name, bus) = line.rsplit_once(',')?;
            let bus = bus.trim().trim_start_matches("00000000:");
            let bus = if bus.starts_with("0000:") {
                bus.to_owned()
            } else {
                format!("0000:{bus}")
            };
            Some(json!({"id":json!(["vulkan", bus]).to_string(),"name":name.trim()}))
        })
        .collect()
}

#[cfg(any(target_os = "macos", test))]
fn parse_devices(bytes: &[u8]) -> Option<Vec<Value>> {
    let names: Vec<String> = serde_json::from_slice(bytes).ok()?;
    // transcribe-cpp uses MTL<ordinal> as its backend name, not the model name.
    // Keep Metal's order, including devices with identical descriptions.
    names
        .into_iter()
        .enumerate()
        .map(|(index, name)| {
            let id = json!(["metal", format!("MTL{index}")]).to_string();
            (!name.trim().is_empty()).then(|| json!({ "id": id, "name": name }))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::pending,
        sync::atomic::{AtomicUsize, Ordering},
    };

    #[test]
    fn nvidia_devices_keep_their_pci_addresses() {
        assert_eq!(
            parse_nvidia_devices(b"GPU A, 00000000:42:00.0\nGPU B, 0000:43:00.0\n"),
            vec![
                json!({"id":r#"["vulkan","0000:42:00.0"]"#,"name":"GPU A"}),
                json!({"id":r#"["vulkan","0000:43:00.0"]"#,"name":"GPU B"}),
            ]
        );
    }

    #[test]
    fn metal_device_ids_follow_api_order_and_preserve_duplicates() {
        assert_eq!(
            parse_devices(br#"["GPU Z","GPU A","GPU A"]"#).unwrap(),
            vec![
                json!({"id":r#"["metal","MTL0"]"#,"name":"GPU Z"}),
                json!({"id":r#"["metal","MTL1"]"#,"name":"GPU A"}),
                json!({"id":r#"["metal","MTL2"]"#,"name":"GPU A"}),
            ]
        );
        assert_eq!(parse_devices(b"[]\n"), Some(vec![]));
        for invalid in ["error", "null", r#"["GPU",null]"#, r#"["","GPU"]"#] {
            assert_eq!(parse_devices(invalid.as_bytes()), None);
        }
    }

    #[tokio::test]
    async fn concurrent_queries_share_a_success_even_with_no_devices() {
        let devices = Devices::default();
        let limit = Duration::from_secs(1);
        let calls = AtomicUsize::new(0);
        let probe = || async {
            calls.fetch_add(1, Ordering::Relaxed);
            tokio::task::yield_now().await;
            Some(Vec::new())
        };
        let (a, b) = tokio::join!(devices.load(probe(), limit), devices.load(probe(), limit));
        assert!(a.is_empty() && b.is_empty());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(devices.devices.initialized());
    }

    #[tokio::test]
    async fn probe_failure_and_timeout_retry_after_one_minute() {
        for timeout in [false, true] {
            let devices = Devices::default();
            let start = Instant::now();
            let failed = async {
                if timeout {
                    pending().await
                } else {
                    None
                }
            };
            assert!(devices.load(failed, Duration::ZERO).await.is_empty());
            let retry_at = devices.retry_at.lock().unwrap().unwrap();
            assert!(retry_at >= start + Duration::from_secs(60));
            assert!(retry_at <= Instant::now() + Duration::from_secs(60));
            let limit = Duration::from_secs(1);
            let probe = || async { parse_devices(br#"["GPU"]"#) };
            assert!(devices.load(probe(), limit).await.is_empty());
            *devices.retry_at.lock().unwrap() = Some(Instant::now());
            let result = devices.load(probe(), limit).await;
            assert_eq!(result[0]["name"], "GPU");
            assert_eq!(devices.load(async { None }, limit).await, result);
        }
    }
}

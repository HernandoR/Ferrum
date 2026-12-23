use super::*;

// This RPC requires environment:maintain. The client supplies an identity,
// never a process group. Rebuild the tree independently of the history cache.
fn deliver(pid: u32, birth: u64, signal: &str) -> Result<(), String> {
    if pid == std::process::id() {
        return Err("Refusing to signal the T3 server process.".into());
    }
    if pid <= 1 || pid > i32::MAX as u32 || birth == 0 || !matches!(signal, "SIGINT" | "SIGKILL") {
        return Err("Invalid process identity or signal.".into());
    }
    #[cfg(target_os = "linux")]
    let handle = {
        use rustix::process::{pidfd_open, Pid as OsPid, PidfdFlags};
        pidfd_open(OsPid::from_raw(pid as i32).unwrap(), PidfdFlags::empty())
            .map_err(|e| e.to_string())?
    };
    let mut system = System::new();
    let descendants = collect(&mut system);
    if !descendants.contains_key(&pid)
        || system.process(Pid::from_u32(std::process::id())).is_none()
    {
        return Err(format!(
            "Process {pid} is not a signalable T3 backend descendant."
        ));
    }
    let process = system
        .process(Pid::from_u32(pid))
        .filter(|p| p.start_time().saturating_mul(1000) == birth)
        .ok_or_else(|| format!("Process {pid} no longer matches the selected process identity."))?;
    #[cfg(target_os = "linux")]
    {
        use rustix::process::{pidfd_send_signal, Signal};
        let _ = process;
        pidfd_send_signal(
            handle,
            if signal == "SIGINT" {
                Signal::INT
            } else {
                Signal::KILL
            },
        )
        .map_err(|e| e.to_string())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let sig = if signal == "SIGINT" {
            sysinfo::Signal::Interrupt
        } else {
            sysinfo::Signal::Kill
        };
        match process.kill_with(sig) {
            Some(true) => Ok(()),
            Some(false) => Err(format!("Could not send {signal} to process {pid}.")),
            None => Err(format!("{signal} is unavailable on this platform.")),
        }
    }
}

pub(super) fn send(input: &Value) -> Value {
    let pid = input["pid"]
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .unwrap_or_default();
    let signal = input["signal"].as_str().unwrap_or_default();
    let result = deliver(
        pid,
        input["startTimeMs"].as_u64().unwrap_or_default(),
        signal,
    );
    json!({"pid":pid,"signal":signal,"signaled":result.is_ok(),"message":result.err().map_or_else(none,some)})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_root_invalid_and_unrelated_processes() {
        assert!(deliver(std::process::id(), 1, "SIGINT").is_err());
        assert!(deliver(0, 1, "SIGKILL").is_err());
        assert!(deliver(2, 0, "SIGINT").is_err());
        assert!(deliver(2, 1, "SIGTERM").is_err());
        let mut system = System::new();
        collect(&mut system);
        let parent = system
            .process(Pid::from_u32(std::process::id()))
            .unwrap()
            .parent()
            .unwrap();
        assert!(!collect(&mut system).contains_key(&parent.as_u32()));
    }

    #[cfg(unix)]
    #[test]
    fn signals_only_a_matching_disposable_child() {
        let mut child = std::process::Command::new("sleep")
            .arg("8")
            .spawn()
            .unwrap();
        let mut system = System::new();
        let tree = collect(&mut system);
        let pid = child.id();
        assert!(tree.contains_key(&pid));
        let birth = system.process(Pid::from_u32(pid)).unwrap().start_time() * 1000;
        assert!(deliver(pid, birth + 1, "SIGKILL").is_err());
        assert!(child.try_wait().unwrap().is_none());
        let result = deliver(pid, birth, "SIGKILL");
        if result.is_err() {
            let _ = child.kill();
        }
        assert!(!child.wait().unwrap().success());
        result.unwrap();
    }
}

use super::*;

fn idle() -> Reading {
    Reading {
        sampled_at: 1000,
        count: 8,
        cpu: Some(0.0),
        total: 16_000_000_000,
        available: 8_700_000_000,
        disk: Some((100 << 30, 500 << 30)),
        cpu_some: Some(0.),
        memory_full: Some(0.),
        memory_some: Some(0.),
        io_full: Some(0.),
        ..Default::default()
    }
}

fn next(sample: &mut Sample, reading: Reading) {
    sample.pressure.update(&reading);
    sample.reading = reading;
}

#[test]
fn same_sample_drives_mcp_warnings_and_scheduler_including_recovery() {
    let mut sample = Sample::default();
    let mut subscription = PressureSubscription::open(&json!({"hostPressure":true})).unwrap();
    assert!(PressureSubscription::open(&json!({})).is_none());
    assert!(PressureSubscription::open(&json!({"hostPressure":false})).is_none());
    next(&mut sample, idle());
    let calm = subscription.update(&sample).unwrap();
    assert_eq!(
        calm,
        json!({"version":1,"type":"hostPressureUpdated","payload":{
        "cpu":"none","memory":"none","io":"none","disk":"none","diskFreeBytes":null,
        "severeSince":{},"heaviestAgents":[]}})
    );
    assert!(subscription.update(&sample).is_none());
    assert_eq!(sample.resources()["cpuUtilization"], 0.);
    assert_eq!(sample.machine()["cpuUsedPercent"], 0);

    let loaded = Reading {
        sampled_at: 6000,
        cpu: Some(0.962),
        cpu_some: Some(60.),
        memory_full: Some(2.),
        disk: Some((1 << 30, 100 << 30)),
        io_full: Some(10.),
        agents: vec![
            AgentUsage {
                name: "codex".into(),
                thread: None,
                memory: 1 << 30,
                cores: Some(0.31),
            },
            AgentUsage {
                name: "claudeAgent".into(),
                thread: Some("thread-1".into()),
                memory: 1 << 20,
                cores: Some(1.96),
            },
        ],
        ..idle()
    };
    next(&mut sample, loaded.clone());
    let payload = subscription.update(&sample).unwrap()["payload"].clone();
    assert_eq!(
        sample.machine()["pressure"],
        json!({"cpu":"severe","memory":"elevated","disk":"severe","io":"elevated"})
    );
    for key in ["cpu", "memory", "disk", "io"] {
        assert_eq!(payload[key], sample.machine()["pressure"][key]);
    }
    assert_eq!(payload["severeSince"], json!({"cpu":6000,"disk":6000}));
    assert_eq!(payload["heaviestAgents"][0]["threadId"], "thread-1");
    assert_eq!(payload["heaviestAgents"][1]["threadId"], Value::Null);
    assert_eq!(payload["heaviestAgents"][1]["cpuCores"], 0.5);
    assert_eq!(sample.machine()["cpuUsedPercent"], 96);
    assert_eq!(sample.machine()["memoryAvailableGb"], 8.7);
    assert_eq!(sample.resources()["cpuUtilization"], 0.962);
    assert_eq!(sample.resources()["totalMemoryBytes"], 16_000_000_000_u64);
    assert_eq!(sample.resources()["sampledAt"], 6000);
    assert_eq!(sample.resources()["diskFreeBytes"], 1 << 30);
    next(
        &mut sample,
        Reading {
            sampled_at: 11000,
            ..loaded.clone()
        },
    );
    assert!(subscription.update(&sample).is_none());
    next(
        &mut sample,
        Reading {
            sampled_at: 16000,
            ..idle()
        },
    );
    assert_eq!(subscription.update(&sample).unwrap(), calm);
    next(
        &mut sample,
        Reading {
            sampled_at: 21000,
            ..loaded
        },
    );
    assert_eq!(sample.sidebar()["severeSince"]["cpu"], 21000);
}

#[test]
fn missing_data_is_not_idle_and_only_expired_warnings_clear() {
    let mut sample = Sample::default();
    next(
        &mut sample,
        Reading {
            io_full: Some(31.),
            ..idle()
        },
    );
    for i in 1..=6 {
        next(
            &mut sample,
            Reading {
                sampled_at: 1000 + i * 5000,
                ..Default::default()
            },
        );
        assert_eq!(
            sample.sidebar()["io"],
            if i < 6 { "severe" } else { "none" }
        );
        assert_eq!(sample.machine()["cpuUsedPercent"], Value::Null);
        assert_eq!(sample.machine()["diskFreeGb"], Value::Null);
        assert_eq!(sample.resources()["cpuUtilization"], Value::Null);
        assert_eq!(sample.resources()["totalMemoryBytes"], 0);
    }
    next(&mut sample, idle());
    assert_eq!(sample.resources()["cpuUtilization"], 0.);
}

#[test]
fn thresholds_and_hysteresis_follow_the_reference() {
    let mut s = Sample::default();
    for (io, expected) in [
        (9.9, "none"),
        (10., "elevated"),
        (4., "elevated"),
        (3.99, "none"),
        (30., "severe"),
        (12., "severe"),
        (11.99, "elevated"),
    ] {
        next(
            &mut s,
            Reading {
                io_full: Some(io),
                ..idle()
            },
        );
        assert_eq!(s.sidebar()["io"], expected);
    }
    let mut cpu = Reading {
        cpu_some: Some(80.),
        cpu: Some(0.8),
        ..idle()
    };
    assert_eq!(cpu.cpu_pressure(Level::None), Some(Level::None));
    assert_eq!(cpu.cpu_pressure(Severe), Some(Severe));
    cpu.cpu_some = None;
    cpu.load_per_cpu = Some(1.6);
    cpu.cpu = Some(0.91);
    assert_eq!(cpu.cpu_pressure(Level::None), Some(Elevated));
    let darwin = Reading {
        darwin_memory: Some(4),
        ..Default::default()
    };
    assert_eq!(darwin.memory_pressure(Level::None), Some(Severe));
    assert_eq!(Level::None.disk(6 << 30, 100 << 30), Elevated);
    assert_eq!(Severe.disk(6 << 30, 100 << 30), Severe);
}

#[test]
fn disk_pressure_tracks_relative_and_absolute_thresholds() {
    let gib = 1 << 30;
    assert_eq!(Level::None.disk(gib, 16 * gib), Level::Elevated);
    assert_eq!(Level::None.disk(4 * gib, 500 * gib), Level::Severe);
    assert_eq!(Level::Severe.disk(6 * gib, 500 * gib), Level::Severe);
    assert_eq!(Level::None.disk(5 * gib, 500 * gib), Level::Elevated);
    assert_eq!(Level::None.disk(20 * gib, 500 * gib), Level::None);
    assert_eq!(Level::Elevated.disk(24 * gib, 500 * gib), Level::Elevated);
    assert_eq!(Level::Elevated.disk(25 * gib, 500 * gib), Level::None);
}

#[test]
fn pid_ownership_is_scoped_and_ends_with_the_agent() {
    let registry = AgentRegistry::default();
    let cli = registry.track(123, "claudeAgent", Some("thread-1"));
    let shared = registry.track(456, "codex", None);
    assert!(AgentRegistry::default().live().is_empty());
    assert_eq!(registry.live()[&123].1.as_deref(), Some("thread-1"));
    assert_eq!(registry.live()[&456].1, None);
    drop((cli, shared));
    assert!(registry.live().is_empty());
}

#[tokio::test]
async fn bounded_storage_probe_keeps_host_sampling_available() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(tokio::sync::Mutex::new(()));
    let blocked = probe.lock().await;
    let sample = probe::read(
        HashMap::new(),
        [dir.path().into(), dir.path().into()],
        probe.clone(),
        Level::None,
    )
    .await;
    assert!(sample.disk.is_none());
    assert!(sample.count > 0);
    drop(blocked);
    let sample = probe::read(
        HashMap::new(),
        [dir.path().into(), dir.path().into()],
        probe,
        Level::None,
    )
    .await;
    assert!(sample
        .disk
        .is_some_and(|(free, total)| total > 0 && free <= total));
}

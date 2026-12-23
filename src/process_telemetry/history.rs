use super::*;

#[derive(Default)]
struct Bucket {
    count: u64,
    sum: f64,
    peak: f64,
    rss: u64,
    processes: usize,
    read: u64,
    written: u64,
}

struct Summary<'a> {
    row: &'a Row,
    count: u64,
    first: i64,
    last: i64,
    sum: f64,
    max: f64,
    cpu_ms: f64,
    peak: u64,
    read: u64,
    written: u64,
}

impl Monitor {
    pub(super) fn history_result(&self, input: &Value, legacy: bool) -> Value {
        let latest = self.history.back().unwrap();
        let window = input["windowMs"]
            .as_u64()
            .unwrap_or_default()
            .clamp(1000, 3600000);
        let width = input["bucketMs"]
            .as_u64()
            .unwrap_or_default()
            .clamp(1000, window);
        let start = latest.at - window as i64;
        let mut buckets: Vec<Bucket> = (0..window.div_ceil(width))
            .map(|_| Bucket::default())
            .collect();
        let mut summaries = BTreeMap::new();
        let mut retained = 0;
        // Always return the full requested window. The incremental flag is
        // optional and must only be set for a partial response.
        for sample in self
            .history
            .iter()
            .filter(|s| s.at >= start && s.at <= latest.at && s.error.is_none())
        {
            retained += 1;
            let i = ((sample.at - start) as u64 / width).min(buckets.len() as u64 - 1);
            let bucket = &mut buckets[i as usize];
            let mut rss = 0;
            let mut cpu = 0.0;
            for row in sample.rows.values() {
                let summary = summaries.entry(row.key).or_insert(Summary {
                    row,
                    first: sample.at,
                    last: sample.at,
                    count: 0,
                    sum: 0.0,
                    max: 0.0,
                    cpu_ms: 0.0,
                    peak: 0,
                    read: 0,
                    written: 0,
                });
                summary.row = row;
                summary.last = sample.at;
                summary.count += 1;
                summary.sum += row.cpu;
                summary.max = summary.max.max(row.cpu);
                summary.peak = summary.peak.max(row.rss);
                summary.cpu_ms +=
                    row.cpu * (sample.interval.min((sample.at - start) as u64) as f64) / 100.;
                summary.read += row.read_delta;
                summary.written += row.write_delta;
                rss += row.rss;
                cpu += row.cpu;
                bucket.read += row.read_delta;
                bucket.written += row.write_delta;
            }
            bucket.count += 1;
            bucket.sum += cpu;
            bucket.peak = bucket.peak.max(cpu);
            bucket.rss = bucket.rss.max(rss);
            bucket.processes = bucket.processes.max(sample.rows.len());
        }
        let buckets: Vec<_> = buckets
            .into_iter()
            .enumerate()
            .map(|(i, b)| {
                let t = start + (i as u64 * width) as i64;
                let mut v = json!({"startedAt":iso(t),"endedAt":iso(latest.at.min(t+width as i64)),
                "avgCpuPercent":b.sum/b.count.max(1) as f64,"maxCpuPercent":b.peak,
                "maxRssBytes":b.rss,"maxProcessCount":b.processes});
                if !legacy {
                    v["ioReadBytes"] = b.read.into();
                    v["ioWriteBytes"] = b.written.into();
                }
                v
            })
            .collect();
        let mut summaries: Vec<_> = summaries.into_values().collect();
        summaries.sort_by(|a, b| b.cpu_ms.total_cmp(&a.cpu_ms).then(b.peak.cmp(&a.peak)));
        let total = summaries.iter().map(|s| s.cpu_ms).sum::<f64>() / 1000.0;
        let top:Vec<_>=summaries.into_iter().take(50).map(|s|{
            let r=s.row;
            let (pid,birth)=r.key;
            let active=latest.rows.contains_key(&r.key);
            let mut entry=json!({"ppid":r.parent,"depth":r.depth,"command":&*r.name,"firstSeenAt":iso(s.first),"lastSeenAt":iso(s.last),
                "currentCpuPercent":if active{r.cpu}else{0.0},"avgCpuPercent":s.sum/s.count as f64,
                "maxCpuPercent":s.max,"currentRssBytes":if active{r.rss}else{0},"sampleCount":s.count});
            if legacy {
                entry["processKey"]=format!("{pid}:{birth}").into();
                entry["pid"]=pid.into();
                entry["isServerRoot"]=(r.depth==0).into();
                entry["cpuSecondsApprox"]=(s.cpu_ms/1000.).into();
                entry["maxRssBytes"]=s.peak.into();
            }else{
                entry["identity"]=json!({"pid":pid,"startTimeMs":birth});
                entry["name"]=json!(&*r.name);
                entry["category"]=r.category.into();
                entry["cpuTimeMs"]=(s.cpu_ms.round() as u64).into();
                entry["peakRssBytes"]=s.peak.into();
                entry["ioReadBytes"]=s.read.into();
                entry["ioWriteBytes"]=s.written.into();
                entry["ioSemantics"]=io_semantics().into();
            }
            entry
        }).collect();
        let mut result = json!({"readAt":iso(latest.at),"windowMs":window,"bucketMs":width,"sampleIntervalMs":INTERVAL_MS,
            "retainedSampleCount":retained,"buckets":buckets,"topProcesses":top});
        if legacy {
            result["totalCpuSecondsApprox"] = total.into();
            result["error"] = latest.error.as_ref().map_or_else(none, |e| {
                some(json!({"failureTag":"ProcessDiagnosticsQueryFailedError","message":e}))
            });
        } else {
            result["health"] = latest.health();
        }
        result
    }
}

# Performance results

The Rust server against the pinned reference, measured by scripts/perf_compare.py on each push to main (.github/workflows/perf.yml); docs/performance.md on main explains the method. One file per run is under results/. This file is generated: do not edit it.

## Latest

Commit `ffb4e913537d`, reference `2e830d77`, 2026-12-10T05:14:19Z, INTEL(R) XEON(R) PLATINUM 8573C (4 CPUs), Linux 7.0.0-1020-azure.

Ratio: how many times smaller, faster or lighter the Rust server is (the reference's median over Rust's, or Rust's over the reference's for turns per second). Medians, with the range in brackets.

| Measure | Rust | Reference | Ratio |
| --- | ---: | ---: | ---: |
| Installed size | 85.3 MiB | 203 MiB | **2.4×** |
| Start to first RPC | 91.8 ms <sub>(88.2–94.9)</sub> | 2621 ms <sub>(2530–2664)</sub> | **28.6×** |
| Memory at idle (RSS) | 45.8 MiB <sub>(45.0–46.4)</sub> | 512 MiB <sub>(511–515)</sub> | **11.2×** |
| CPU while idle (per 10 s) | 10.00 ms <sub>(0.00–10.00)</sub> | 30.0 ms <sub>(20.0–30.0)</sub> | **3.0×** |
| CPU while idle, large database with clients (per 10 s) | 15.0 ms <sub>(10.0–20.0)</sub> | 35.0 ms <sub>(30.0–40.0)</sub> | **2.3×** |
| Memory at idle, large database | 189 MiB <sub>(182–195)</sub> | 521 MiB <sub>(515–527)</sub> | **2.8×** |
| Peak memory, 3 clients opening long threads | 303 MiB | 1117 MiB | **3.7×** |
| GET / p99 while 3 clients open long threads | 3.29 ms | 56.0 ms | **17.0×** |
| Peak memory, Codex turns | 64.2 MiB <sub>(64.0–65.0)</sub> | 652 MiB <sub>(649–664)</sub> | **10.2×** |
| Peak memory, Claude turns | 63.3 MiB <sub>(62.6–63.7)</sub> | 672 MiB <sub>(652–674)</sub> | **10.6×** |
| Codex turns per second | 4.08 /s <sub>(3.99–4.25)</sub> | 5.58 /s <sub>(5.57–5.64)</sub> | **0.7×** |
| Claude turns per second | 3.30 /s <sub>(3.29–3.30)</sub> | 4.60 /s <sub>(4.56–4.66)</sub> | **0.7×** |
| CPU per Codex turn | 275 ms <sub>(265–283)</sub> | 289 ms <sub>(283–296)</sub> | **1.0×** |
| CPU per Claude turn | 380 ms <sub>(377–382)</sub> | 369 ms <sub>(368–375)</sub> | **1.0×** |
| server.getConfig p50 | 3.55 ms <sub>(3.39–3.57)</sub> | 4.84 ms <sub>(4.82–4.89)</sub> | **1.4×** |
| server.getConfig p95 | 3.62 ms <sub>(3.59–3.65)</sub> | 5.53 ms <sub>(5.43–5.65)</sub> | **1.5×** |
| server.getSettings p50 | 0.49 ms <sub>(0.44–0.52)</sub> | 0.80 ms <sub>(0.79–0.81)</sub> | **1.6×** |
| server.getSettings p95 | 0.58 ms <sub>(0.57–0.60)</sub> | 1.04 ms <sub>(0.94–1.08)</sub> | **1.8×** |
| orchestration.subscribeShell p50 | 1.82 ms <sub>(1.77–1.82)</sub> | 3.70 ms <sub>(3.62–3.71)</sub> | **2.0×** |
| orchestration.subscribeShell p95 | 1.95 ms <sub>(1.92–2.01)</sub> | 5.37 ms <sub>(5.34–5.80)</sub> | **2.8×** |
| orchestration.subscribeThread p50 | 5.90 ms <sub>(5.89–5.93)</sub> | 14.6 ms <sub>(13.7–14.7)</sub> | **2.5×** |
| orchestration.subscribeThread p95 | 6.13 ms <sub>(6.11–6.36)</sub> | 16.6 ms <sub>(16.5–16.9)</sub> | **2.7×** |
| orchestration.getThreadProjection p50 | 5.26 ms <sub>(5.23–5.33)</sub> | 11.3 ms <sub>(11.0–11.9)</sub> | **2.1×** |
| orchestration.getThreadProjection p95 | 5.34 ms <sub>(5.34–5.51)</sub> | 13.2 ms <sub>(13.1–13.2)</sub> | **2.5×** |
| orchestration.getTurnDiff p50 | 1.39 ms <sub>(1.38–1.44)</sub> | 18.3 ms <sub>(18.2–18.3)</sub> | **13.1×** |
| orchestration.getTurnDiff p95 | 1.49 ms <sub>(1.49–1.50)</sub> | 20.2 ms <sub>(20.1–20.2)</sub> | **13.5×** |

Installed size: Rust is one binary (85.3 MiB). The reference is Node (143.4 MiB), its bundle (23.1 MiB) and 21 external packages (143.2 MiB), 309.6 MiB in all; the table leaves out the 106.7 MiB of packages for features Rust lacks (local speech-to-text, Cursor turns).

Startup: 5 runs per server after one warm-up; idle measured over 10 s after 3 s. Latency: 3 servers each, 200 calls per RPC after 20 warm-up calls. Turns: 8 threads at once, 5 turns each, 3 runs.

## History

Ratios (Rust against the reference, higher is better for Rust) by commit, newest first.

| Date | Commit | Installed size | Start to first RPC | Memory at idle (RSS) | CPU while idle (per 10 s) | CPU while idle, large database with clients (per 10 s) | Memory at idle, large database | Peak memory, 3 clients opening long threads | GET / p99 while 3 clients open long threads | Peak memory, Codex turns | Peak memory, Claude turns | Codex turns per second | Claude turns per second | CPU per Codex turn | CPU per Claude turn |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-12-10 | `ffb4e913` | 2.4× | 28.6× | 11.2× | 3.0× | 2.3× | 2.8× | 3.7× | 17.0× | 10.2× | 10.6× | 0.7× | 0.7× | 1.0× | 1.0× |

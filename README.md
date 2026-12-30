# Performance results

The Rust server against the pinned reference, measured by scripts/perf_compare.py on each push to main (.github/workflows/perf.yml); docs/performance.md on main explains the method. One file per run is under results/. This file is generated: do not edit it.

## Latest

Commit `8c4972128e12`, reference `d6af543d`, 2026-12-30T06:33:36Z, AMD EPYC 9V45 96-Core Processor (4 CPUs), Linux 7.0.0-1020-azure.

Ratio: how many times smaller, faster or lighter the Rust server is (the reference's median over Rust's, or Rust's over the reference's for turns per second). Medians, with the range in brackets.

| Measure | Rust | Reference | Ratio |
| --- | ---: | ---: | ---: |
| Installed size | 96.4 MiB | 207 MiB | **2.2×** |
| Start to first RPC | 83.5 ms <sub>(81.2–85.2)</sub> | 1840 ms <sub>(1795–1876)</sub> | **22.0×** |
| Memory at idle (RSS) | 51.0 MiB <sub>(50.7–51.2)</sub> | 497 MiB <sub>(496–499)</sub> | **9.7×** |
| CPU while idle (per 10 s) | 10.00 ms <sub>(0.00–20.0)</sub> | 20.0 ms <sub>(10.00–30.0)</sub> | **2.0×** |
| CPU while idle, large database with clients (per 10 s) | 15.0 ms <sub>(10.0–20.0)</sub> | 15.0 ms <sub>(10.00–20.0)</sub> | **1.0×** |
| Memory at idle, large database | 174 MiB <sub>(170–179)</sub> | 469 MiB <sub>(463–475)</sub> | **2.7×** |
| Peak memory, 3 clients opening long threads | 107 MiB | 576 MiB | **5.4×** |
| GET / p99 while 3 clients open long threads | 1.95 ms | 48.2 ms | **24.8×** |
| Peak memory, Codex turns | 72.4 MiB <sub>(68.3–72.7)</sub> | 610 MiB <sub>(607–617)</sub> | **8.4×** |
| Peak memory, Claude turns | 71.0 MiB <sub>(70.5–71.5)</sub> | 621 MiB <sub>(618–625)</sub> | **8.7×** |
| Codex turns per second | 6.70 /s <sub>(6.57–7.38)</sub> | 7.98 /s <sub>(7.97–8.26)</sub> | **0.8×** |
| Claude turns per second | 5.04 /s <sub>(4.99–5.08)</sub> | 6.94 /s <sub>(6.90–7.13)</sub> | **0.7×** |
| CPU per Codex turn | 191 ms <sub>(169–194)</sub> | 201 ms <sub>(198–201)</sub> | **1.1×** |
| CPU per Claude turn | 277 ms <sub>(273–278)</sub> | 236 ms <sub>(231–238)</sub> | **0.9×** |
| server.getConfig p50 | 2.19 ms <sub>(2.04–2.28)</sub> | 2.96 ms <sub>(2.85–2.96)</sub> | **1.3×** |
| server.getConfig p95 | 2.35 ms <sub>(2.17–3.58)</sub> | 3.53 ms <sub>(3.51–3.59)</sub> | **1.5×** |
| server.getSettings p50 | 0.30 ms <sub>(0.27–0.31)</sub> | 0.38 ms <sub>(0.37–0.41)</sub> | **1.3×** |
| server.getSettings p95 | 0.32 ms <sub>(0.29–0.33)</sub> | 0.55 ms <sub>(0.54–0.57)</sub> | **1.7×** |
| orchestration.subscribeShell p50 | 1.03 ms <sub>(1.00–1.08)</sub> | 2.11 ms <sub>(2.09–2.17)</sub> | **2.0×** |
| orchestration.subscribeShell p95 | 1.09 ms <sub>(1.09–1.12)</sub> | 3.58 ms <sub>(3.02–3.66)</sub> | **3.3×** |
| orchestration.subscribeThread p50 | 3.43 ms <sub>(3.39–3.51)</sub> | 7.60 ms <sub>(7.59–8.48)</sub> | **2.2×** |
| orchestration.subscribeThread p95 | 3.60 ms <sub>(3.54–3.72)</sub> | 9.58 ms <sub>(9.33–10.6)</sub> | **2.7×** |
| orchestration.getThreadProjection p50 | 3.12 ms <sub>(3.11–3.20)</sub> | 6.20 ms <sub>(5.74–6.50)</sub> | **2.0×** |
| orchestration.getThreadProjection p95 | 3.24 ms <sub>(3.20–3.30)</sub> | 6.85 ms <sub>(6.71–8.21)</sub> | **2.1×** |
| orchestration.getTurnDiff p50 | 1.32 ms <sub>(1.32–1.34)</sub> | 16.0 ms <sub>(16.0–16.1)</sub> | **12.1×** |
| orchestration.getTurnDiff p95 | 1.37 ms <sub>(1.37–1.40)</sub> | 17.9 ms <sub>(17.9–18.1)</sub> | **13.1×** |

Installed size: Rust is one binary (96.4 MiB). The reference is Node (145.8 MiB), its bundle (14.0 MiB) and 23 external packages (148.9 MiB), 308.7 MiB in all; the table leaves out the 101.3 MiB of packages for features Rust lacks (local speech-to-text, Cursor turns).

Startup: 5 runs per server after one warm-up; idle measured over 10 s after 3 s. Latency: 3 servers each, 200 calls per RPC after 20 warm-up calls. Turns: 8 threads at once, 5 turns each, 3 runs.

## History

Ratios (Rust against the reference, higher is better for Rust) by commit, newest first.

| Date | Commit | Installed size | Start to first RPC | Memory at idle (RSS) | CPU while idle (per 10 s) | CPU while idle, large database with clients (per 10 s) | Memory at idle, large database | Peak memory, 3 clients opening long threads | GET / p99 while 3 clients open long threads | Peak memory, Codex turns | Peak memory, Claude turns | Codex turns per second | Claude turns per second | CPU per Codex turn | CPU per Claude turn |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-12-30 | `8c497212` | 2.2× | 22.0× | 9.7× | 2.0× | 1.0× | 2.7× | 5.4× | 24.8× | 8.4× | 8.7× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-29 | `b62196ed` | 2.1× | 25.6× | 9.7× | 1.0× | 0.7× | 2.7× | 5.5× | 3.3× | 8.4× | 8.7× | 0.9× | 0.8× | 1.1× | 0.9× |
| 2026-12-24 | `fc6b3d30` | 2.1× | 20.4× | 9.7× | 2.0× | 1.0× | 2.5× | 5.1× | 17.3× | 8.6× | 9.0× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-10 | `ffb4e913` | 2.4× | 28.6× | 11.2× | 3.0× | 2.3× | 2.8× | 3.7× | 17.0× | 10.2× | 10.6× | 0.7× | 0.7× | 1.0× | 1.0× |

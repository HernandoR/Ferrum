# Performance results

The Rust server against the pinned reference, measured by scripts/perf_compare.py on each push to main (.github/workflows/perf.yml); docs/performance.md on main explains the method. One file per run is under results/. This file is generated: do not edit it.

## Latest

Commit `b62196edb7b0`, reference `d6af543d`, 2026-12-29T16:30:30Z, AMD EPYC 7763 64-Core Processor (4 CPUs), Linux 7.0.0-1020-azure.

Ratio: how many times smaller, faster or lighter the Rust server is (the reference's median over Rust's, or Rust's over the reference's for turns per second). Medians, with the range in brackets.

| Measure | Rust | Reference | Ratio |
| --- | ---: | ---: | ---: |
| Installed size | 96.9 MiB | 207 MiB | **2.1×** |
| Start to first RPC | 126 ms <sub>(124–131)</sub> | 3218 ms <sub>(3158–3320)</sub> | **25.6×** |
| Memory at idle (RSS) | 51.0 MiB <sub>(50.3–51.5)</sub> | 497 MiB <sub>(496–497)</sub> | **9.7×** |
| CPU while idle (per 10 s) | 20.0 ms <sub>(10.00–30.0)</sub> | 20.0 ms <sub>(20.0–30.0)</sub> | **1.0×** |
| CPU while idle, large database with clients (per 10 s) | 30.0 ms <sub>(30.0–30.0)</sub> | 20.0 ms <sub>(20.0–20.0)</sub> | **0.7×** |
| Memory at idle, large database | 174 MiB <sub>(171–177)</sub> | 465 MiB <sub>(465–466)</sub> | **2.7×** |
| Peak memory, 3 clients opening long threads | 102 MiB | 560 MiB | **5.5×** |
| GET / p99 while 3 clients open long threads | 10.2 ms | 34.2 ms | **3.3×** |
| Peak memory, Codex turns | 71.8 MiB <sub>(71.7–72.7)</sub> | 605 MiB <sub>(600–610)</sub> | **8.4×** |
| Peak memory, Claude turns | 71.1 MiB <sub>(70.9–71.2)</sub> | 615 MiB <sub>(614–617)</sub> | **8.7×** |
| Codex turns per second | 3.78 /s <sub>(3.66–3.82)</sub> | 4.11 /s <sub>(4.07–4.27)</sub> | **0.9×** |
| Claude turns per second | 3.01 /s <sub>(3.00–3.03)</sub> | 3.65 /s <sub>(3.49–3.66)</sub> | **0.8×** |
| CPU per Codex turn | 354 ms <sub>(350–360)</sub> | 378 ms <sub>(366–382)</sub> | **1.1×** |
| CPU per Claude turn | 480 ms <sub>(476–483)</sub> | 436 ms <sub>(433–456)</sub> | **0.9×** |
| server.getConfig p50 | 4.10 ms <sub>(3.93–4.11)</sub> | 7.24 ms <sub>(7.06–7.27)</sub> | **1.8×** |
| server.getConfig p95 | 4.34 ms <sub>(4.14–4.47)</sub> | 8.13 ms <sub>(7.92–8.14)</sub> | **1.9×** |
| server.getSettings p50 | 0.62 ms <sub>(0.61–0.64)</sub> | 0.70 ms <sub>(0.68–0.74)</sub> | **1.1×** |
| server.getSettings p95 | 0.66 ms <sub>(0.65–0.67)</sub> | 0.98 ms <sub>(0.91–1.00)</sub> | **1.5×** |
| orchestration.subscribeShell p50 | 1.92 ms <sub>(1.88–1.98)</sub> | 4.83 ms <sub>(4.71–4.97)</sub> | **2.5×** |
| orchestration.subscribeShell p95 | 2.17 ms <sub>(2.02–2.28)</sub> | 6.69 ms <sub>(6.68–7.58)</sub> | **3.1×** |
| orchestration.subscribeThread p50 | 6.42 ms <sub>(6.25–6.47)</sub> | 16.7 ms <sub>(16.5–16.8)</sub> | **2.6×** |
| orchestration.subscribeThread p95 | 7.11 ms <sub>(6.88–7.53)</sub> | 19.1 ms <sub>(19.0–19.2)</sub> | **2.7×** |
| orchestration.getThreadProjection p50 | 5.65 ms <sub>(5.56–5.66)</sub> | 14.1 ms <sub>(14.0–14.5)</sub> | **2.5×** |
| orchestration.getThreadProjection p95 | 5.95 ms <sub>(5.95–6.03)</sub> | 15.4 ms <sub>(15.4–15.7)</sub> | **2.6×** |
| orchestration.getTurnDiff p50 | 1.99 ms <sub>(1.90–2.00)</sub> | 30.4 ms <sub>(30.1–30.4)</sub> | **15.3×** |
| orchestration.getTurnDiff p95 | 2.15 ms <sub>(2.04–2.21)</sub> | 34.2 ms <sub>(34.1–34.4)</sub> | **15.9×** |

Installed size: Rust is one binary (96.9 MiB). The reference is Node (145.8 MiB), its bundle (14.0 MiB) and 23 external packages (148.9 MiB), 308.7 MiB in all; the table leaves out the 101.3 MiB of packages for features Rust lacks (local speech-to-text, Cursor turns).

Startup: 5 runs per server after one warm-up; idle measured over 10 s after 3 s. Latency: 3 servers each, 200 calls per RPC after 20 warm-up calls. Turns: 8 threads at once, 5 turns each, 3 runs.

## History

Ratios (Rust against the reference, higher is better for Rust) by commit, newest first.

| Date | Commit | Installed size | Start to first RPC | Memory at idle (RSS) | CPU while idle (per 10 s) | CPU while idle, large database with clients (per 10 s) | Memory at idle, large database | Peak memory, 3 clients opening long threads | GET / p99 while 3 clients open long threads | Peak memory, Codex turns | Peak memory, Claude turns | Codex turns per second | Claude turns per second | CPU per Codex turn | CPU per Claude turn |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-12-29 | `b62196ed` | 2.1× | 25.6× | 9.7× | 1.0× | 0.7× | 2.7× | 5.5× | 3.3× | 8.4× | 8.7× | 0.9× | 0.8× | 1.1× | 0.9× |
| 2026-12-24 | `fc6b3d30` | 2.1× | 20.4× | 9.7× | 2.0× | 1.0× | 2.5× | 5.1× | 17.3× | 8.6× | 9.0× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-10 | `ffb4e913` | 2.4× | 28.6× | 11.2× | 3.0× | 2.3× | 2.8× | 3.7× | 17.0× | 10.2× | 10.6× | 0.7× | 0.7× | 1.0× | 1.0× |

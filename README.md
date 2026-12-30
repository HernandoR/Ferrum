# Performance results

The Rust server against the pinned reference, measured by scripts/perf_compare.py on each push to main (.github/workflows/perf.yml); docs/performance.md on main explains the method. One file per run is under results/. This file is generated: do not edit it.

## Latest

Commit `d4211107d912`, reference `54edf6af`, 2026-12-30T23:14:02Z, AMD EPYC 9V74 80-Core Processor (4 CPUs), Linux 7.0.0-1020-azure.

Ratio: how many times smaller, faster or lighter the Rust server is (the reference's median over Rust's, or Rust's over the reference's for turns per second). Medians, with the range in brackets.

| Measure | Rust | Reference | Ratio |
| --- | ---: | ---: | ---: |
| Installed size | 103 MiB | 503 MiB | **4.9×** |
| Start to first RPC | 135 ms <sub>(133–158)</sub> | 2455 ms <sub>(2405–2482)</sub> | **18.2×** |
| Memory at idle (RSS) | 54.8 MiB <sub>(53.7–55.1)</sub> | 445 MiB <sub>(442–447)</sub> | **8.1×** |
| CPU while idle (per 10 s) | 10.0 ms <sub>(10.00–20.0)</sub> | 20.0 ms <sub>(20.0–30.0)</sub> | **2.0×** |
| CPU while idle, large database with clients (per 10 s) | 25.0 ms <sub>(20.0–30.0)</sub> | 20.0 ms <sub>(20.0–20.0)</sub> | **0.8×** |
| Memory at idle, large database | 187 MiB <sub>(172–203)</sub> | 454 MiB <sub>(449–459)</sub> | **2.4×** |
| Peak memory, 3 clients opening long threads | 123 MiB | 495 MiB | **4.0×** |
| GET / p99 while 3 clients open long threads | 2.49 ms | 18.5 ms | **7.4×** |
| Peak memory, Codex turns | 75.6 MiB <sub>(75.4–76.4)</sub> | 587 MiB <sub>(586–587)</sub> | **7.8×** |
| Peak memory, Claude turns | 73.9 MiB <sub>(73.7–73.9)</sub> | 611 MiB <sub>(611–615)</sub> | **8.3×** |
| Codex turns per second | 4.34 /s <sub>(4.10–4.73)</sub> | 6.31 /s <sub>(6.24–6.44)</sub> | **0.7×** |
| Claude turns per second | 3.05 /s <sub>(3.01–3.27)</sub> | 5.48 /s <sub>(5.44–5.67)</sub> | **0.6×** |
| CPU per Codex turn | 286 ms <sub>(260–293)</sub> | 252 ms <sub>(241–259)</sub> | **0.9×** |
| CPU per Claude turn | 344 ms <sub>(344–356)</sub> | 297 ms <sub>(288–303)</sub> | **0.9×** |
| server.getConfig p50 | 3.04 ms <sub>(3.02–3.09)</sub> | 3.93 ms <sub>(3.90–4.33)</sub> | **1.3×** |
| server.getConfig p95 | 3.15 ms <sub>(3.11–3.16)</sub> | 4.53 ms <sub>(4.28–4.97)</sub> | **1.4×** |
| server.getSettings p50 | 0.50 ms <sub>(0.49–0.50)</sub> | 0.53 ms <sub>(0.53–0.54)</sub> | **1.1×** |
| server.getSettings p95 | 0.51 ms <sub>(0.51–0.53)</sub> | 0.65 ms <sub>(0.62–0.68)</sub> | **1.3×** |
| orchestration.subscribeShell p50 | 1.40 ms <sub>(1.40–1.46)</sub> | 2.78 ms <sub>(2.73–3.05)</sub> | **2.0×** |
| orchestration.subscribeShell p95 | 1.48 ms <sub>(1.47–1.51)</sub> | 3.93 ms <sub>(3.90–4.19)</sub> | **2.7×** |
| orchestration.subscribeThread p50 | 4.52 ms <sub>(4.49–4.59)</sub> | 9.34 ms <sub>(8.12–9.63)</sub> | **2.1×** |
| orchestration.subscribeThread p95 | 4.68 ms <sub>(4.65–4.80)</sub> | 11.4 ms <sub>(9.79–12.1)</sub> | **2.4×** |
| orchestration.getThreadProjection p50 | 4.11 ms <sub>(4.10–4.31)</sub> | 7.76 ms <sub>(6.77–8.57)</sub> | **1.9×** |
| orchestration.getThreadProjection p95 | 4.23 ms <sub>(4.18–4.38)</sub> | 9.60 ms <sub>(8.38–10.3)</sub> | **2.3×** |
| orchestration.getTurnDiff p50 | 1.49 ms <sub>(1.49–1.51)</sub> | 18.0 ms <sub>(17.2–20.1)</sub> | **12.1×** |
| orchestration.getTurnDiff p95 | 1.55 ms <sub>(1.54–1.57)</sub> | 20.6 ms <sub>(19.6–23.6)</sub> | **13.3×** |

Installed size: Rust is one binary (102.6 MiB). The reference is Node (145.8 MiB), its bundle (15.9 MiB) and 39 external packages (447.1 MiB), 608.8 MiB in all; the table leaves out the 105.7 MiB of packages for features Rust lacks (local speech-to-text, Cursor turns).

Startup: 5 runs per server after one warm-up; idle measured over 10 s after 3 s. Latency: 3 servers each, 200 calls per RPC after 20 warm-up calls. Turns: 8 threads at once, 5 turns each, 3 runs.

## History

Ratios (Rust against the reference, higher is better for Rust) by commit, newest first.

| Date | Commit | Installed size | Start to first RPC | Memory at idle (RSS) | CPU while idle (per 10 s) | CPU while idle, large database with clients (per 10 s) | Memory at idle, large database | Peak memory, 3 clients opening long threads | GET / p99 while 3 clients open long threads | Peak memory, Codex turns | Peak memory, Claude turns | Codex turns per second | Claude turns per second | CPU per Codex turn | CPU per Claude turn |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-12-30 | `d4211107` | 4.9× | 18.2× | 8.1× | 2.0× | 0.8× | 2.4× | 4.0× | 7.4× | 7.8× | 8.3× | 0.7× | 0.6× | 0.9× | 0.9× |
| 2026-12-30 | `bc91d2ce` | 4.9× | 20.8× | 8.2× | 2.0× | 1.1× | 3.0× | 4.4× | 5.6× | 7.7× | 8.3× | 0.8× | 0.7× | 1.0× | 1.0× |
| 2026-12-30 | `cb69bb66` | 2.1× | 25.6× | 9.7× | 1.0× | 1.0× | 2.8× | 5.4× | 22.5× | 8.4× | 8.7× | 0.9× | 0.8× | 1.0× | 0.9× |
| 2026-12-30 | `8c497212` | 2.2× | 22.0× | 9.7× | 2.0× | 1.0× | 2.7× | 5.4× | 24.8× | 8.4× | 8.7× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-29 | `b62196ed` | 2.1× | 25.6× | 9.7× | 1.0× | 0.7× | 2.7× | 5.5× | 3.3× | 8.4× | 8.7× | 0.9× | 0.8× | 1.1× | 0.9× |
| 2026-12-24 | `fc6b3d30` | 2.1× | 20.4× | 9.7× | 2.0× | 1.0× | 2.5× | 5.1× | 17.3× | 8.6× | 9.0× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-10 | `ffb4e913` | 2.4× | 28.6× | 11.2× | 3.0× | 2.3× | 2.8× | 3.7× | 17.0× | 10.2× | 10.6× | 0.7× | 0.7× | 1.0× | 1.0× |

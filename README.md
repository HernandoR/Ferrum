# Performance results

The Rust server against the pinned reference, measured by scripts/perf_compare.py on each push to main (.github/workflows/perf.yml); docs/performance.md on main explains the method. One file per run is under results/. This file is generated: do not edit it.

## Latest

Commit `cb69bb6689fa`, reference `d6af543d`, 2026-12-30T16:50:59Z, AMD EPYC 7763 64-Core Processor (4 CPUs), Linux 7.0.0-1020-azure.

Ratio: how many times smaller, faster or lighter the Rust server is (the reference's median over Rust's, or Rust's over the reference's for turns per second). Medians, with the range in brackets.

| Measure | Rust | Reference | Ratio |
| --- | ---: | ---: | ---: |
| Installed size | 96.7 MiB | 207 MiB | **2.1×** |
| Start to first RPC | 112 ms <sub>(111–123)</sub> | 2864 ms <sub>(2861–2895)</sub> | **25.6×** |
| Memory at idle (RSS) | 50.9 MiB <sub>(49.9–51.3)</sub> | 495 MiB <sub>(494–497)</sub> | **9.7×** |
| CPU while idle (per 10 s) | 20.0 ms <sub>(10.0–20.0)</sub> | 20.0 ms <sub>(10.00–30.0)</sub> | **1.0×** |
| CPU while idle, large database with clients (per 10 s) | 20.0 ms <sub>(20.0–20.0)</sub> | 20.0 ms <sub>(20.0–20.0)</sub> | **1.0×** |
| Memory at idle, large database | 169 MiB <sub>(169–169)</sub> | 466 MiB <sub>(466–466)</sub> | **2.8×** |
| Peak memory, 3 clients opening long threads | 108 MiB | 584 MiB | **5.4×** |
| GET / p99 while 3 clients open long threads | 1.92 ms | 43.2 ms | **22.5×** |
| Peak memory, Codex turns | 71.6 MiB <sub>(70.9–72.4)</sub> | 600 MiB <sub>(595–608)</sub> | **8.4×** |
| Peak memory, Claude turns | 70.6 MiB <sub>(67.7–71.2)</sub> | 616 MiB <sub>(614–617)</sub> | **8.7×** |
| Codex turns per second | 4.23 /s <sub>(4.12–4.38)</sub> | 4.90 /s <sub>(4.86–4.97)</sub> | **0.9×** |
| Claude turns per second | 3.36 /s <sub>(3.33–3.64)</sub> | 4.26 /s <sub>(4.21–4.31)</sub> | **0.8×** |
| CPU per Codex turn | 313 ms <sub>(293–320)</sub> | 319 ms <sub>(318–322)</sub> | **1.0×** |
| CPU per Claude turn | 422 ms <sub>(384–423)</sub> | 375 ms <sub>(371–375)</sub> | **0.9×** |
| server.getConfig p50 | 3.52 ms <sub>(3.50–3.64)</sub> | 5.26 ms <sub>(5.17–5.68)</sub> | **1.5×** |
| server.getConfig p95 | 3.67 ms <sub>(3.63–3.72)</sub> | 6.23 ms <sub>(5.86–6.92)</sub> | **1.7×** |
| server.getSettings p50 | 0.58 ms <sub>(0.57–0.62)</sub> | 0.67 ms <sub>(0.64–0.67)</sub> | **1.2×** |
| server.getSettings p95 | 0.61 ms <sub>(0.60–0.68)</sub> | 0.87 ms <sub>(0.83–0.92)</sub> | **1.4×** |
| orchestration.subscribeShell p50 | 1.83 ms <sub>(1.82–1.84)</sub> | 3.86 ms <sub>(3.82–3.89)</sub> | **2.1×** |
| orchestration.subscribeShell p95 | 1.95 ms <sub>(1.95–2.01)</sub> | 5.17 ms <sub>(4.61–5.30)</sub> | **2.6×** |
| orchestration.subscribeThread p50 | 5.69 ms <sub>(5.66–5.74)</sub> | 14.0 ms <sub>(14.0–14.1)</sub> | **2.5×** |
| orchestration.subscribeThread p95 | 5.82 ms <sub>(5.77–5.91)</sub> | 16.1 ms <sub>(16.0–16.4)</sub> | **2.8×** |
| orchestration.getThreadProjection p50 | 5.31 ms <sub>(5.30–5.35)</sub> | 11.2 ms <sub>(11.1–11.3)</sub> | **2.1×** |
| orchestration.getThreadProjection p95 | 5.42 ms <sub>(5.39–5.46)</sub> | 12.4 ms <sub>(12.2–12.6)</sub> | **2.3×** |
| orchestration.getTurnDiff p50 | 1.77 ms <sub>(1.77–1.77)</sub> | 22.9 ms <sub>(22.9–23.2)</sub> | **13.0×** |
| orchestration.getTurnDiff p95 | 1.82 ms <sub>(1.81–1.82)</sub> | 25.7 ms <sub>(25.4–25.8)</sub> | **14.1×** |

Installed size: Rust is one binary (96.7 MiB). The reference is Node (145.8 MiB), its bundle (14.0 MiB) and 23 external packages (148.9 MiB), 308.7 MiB in all; the table leaves out the 101.3 MiB of packages for features Rust lacks (local speech-to-text, Cursor turns).

Startup: 5 runs per server after one warm-up; idle measured over 10 s after 3 s. Latency: 3 servers each, 200 calls per RPC after 20 warm-up calls. Turns: 8 threads at once, 5 turns each, 3 runs.

## History

Ratios (Rust against the reference, higher is better for Rust) by commit, newest first.

| Date | Commit | Installed size | Start to first RPC | Memory at idle (RSS) | CPU while idle (per 10 s) | CPU while idle, large database with clients (per 10 s) | Memory at idle, large database | Peak memory, 3 clients opening long threads | GET / p99 while 3 clients open long threads | Peak memory, Codex turns | Peak memory, Claude turns | Codex turns per second | Claude turns per second | CPU per Codex turn | CPU per Claude turn |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-12-30 | `cb69bb66` | 2.1× | 25.6× | 9.7× | 1.0× | 1.0× | 2.8× | 5.4× | 22.5× | 8.4× | 8.7× | 0.9× | 0.8× | 1.0× | 0.9× |
| 2026-12-30 | `8c497212` | 2.2× | 22.0× | 9.7× | 2.0× | 1.0× | 2.7× | 5.4× | 24.8× | 8.4× | 8.7× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-29 | `b62196ed` | 2.1× | 25.6× | 9.7× | 1.0× | 0.7× | 2.7× | 5.5× | 3.3× | 8.4× | 8.7× | 0.9× | 0.8× | 1.1× | 0.9× |
| 2026-12-24 | `fc6b3d30` | 2.1× | 20.4× | 9.7× | 2.0× | 1.0× | 2.5× | 5.1× | 17.3× | 8.6× | 9.0× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-10 | `ffb4e913` | 2.4× | 28.6× | 11.2× | 3.0× | 2.3× | 2.8× | 3.7× | 17.0× | 10.2× | 10.6× | 0.7× | 0.7× | 1.0× | 1.0× |

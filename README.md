# Performance results

The Rust server against the pinned reference, measured by scripts/perf_compare.py on each push to main (.github/workflows/perf.yml); docs/performance.md on main explains the method. One file per run is under results/. This file is generated: do not edit it.

## Latest

Commit `6b45026fbf9d`, reference `54edf6af`, 2027-01-01T01:25:51Z, AMD EPYC 9V74 80-Core Processor (4 CPUs), Linux 7.0.0-1020-azure.

Ratio: how many times smaller, faster or lighter the Rust server is (the reference's median over Rust's, or Rust's over the reference's for turns per second). Medians, with the range in brackets.

| Measure | Rust | Reference | Ratio |
| --- | ---: | ---: | ---: |
| Installed size | 103 MiB | 503 MiB | **4.9×** |
| Start to first RPC | 180 ms <sub>(146–499)</sub> | 2507 ms <sub>(2426–2617)</sub> | **13.9×** |
| Memory at idle (RSS) | 54.1 MiB <sub>(53.4–54.2)</sub> | 445 MiB <sub>(442–446)</sub> | **8.2×** |
| CPU while idle (per 10 s) | 20.0 ms <sub>(20.0–20.0)</sub> | 20.0 ms <sub>(20.0–40.0)</sub> | **1.0×** |
| CPU while idle, large database with clients (per 10 s) | 25.0 ms <sub>(20.0–30.0)</sub> | 140 ms <sub>(30.0–250)</sub> | **5.6×** |
| Memory at idle, large database | 165 MiB <sub>(162–168)</sub> | 456 MiB <sub>(455–457)</sub> | **2.8×** |
| Peak memory, 3 clients opening long threads | 120 MiB | 506 MiB | **4.2×** |
| GET / p99 while 3 clients open long threads | 1.50 ms | 10.2 ms | **6.8×** |
| Peak memory, Codex turns | 76.4 MiB <sub>(75.6–76.5)</sub> | 583 MiB <sub>(582–584)</sub> | **7.6×** |
| Peak memory, Claude turns | 72.6 MiB <sub>(71.5–73.8)</sub> | 612 MiB <sub>(609–615)</sub> | **8.4×** |
| Codex turns per second | 3.89 /s <sub>(3.50–3.99)</sub> | 6.27 /s <sub>(6.21–6.60)</sub> | **0.6×** |
| Claude turns per second | 2.65 /s <sub>(2.60–3.09)</sub> | 5.33 /s <sub>(4.99–5.60)</sub> | **0.5×** |
| CPU per Codex turn | 294 ms <sub>(279–297)</sub> | 253 ms <sub>(244–262)</sub> | **0.9×** |
| CPU per Claude turn | 350 ms <sub>(340–357)</sub> | 303 ms <sub>(294–312)</sub> | **0.9×** |
| server.getConfig p50 | 3.00 ms <sub>(3.00–3.11)</sub> | 4.33 ms <sub>(3.93–4.68)</sub> | **1.4×** |
| server.getConfig p95 | 3.09 ms <sub>(3.05–3.30)</sub> | 5.15 ms <sub>(4.39–5.60)</sub> | **1.7×** |
| server.getSettings p50 | 0.46 ms <sub>(0.46–0.50)</sub> | 0.53 ms <sub>(0.53–0.55)</sub> | **1.2×** |
| server.getSettings p95 | 0.50 ms <sub>(0.49–0.55)</sub> | 0.66 ms <sub>(0.64–0.67)</sub> | **1.3×** |
| orchestration.subscribeShell p50 | 1.46 ms <sub>(1.40–1.48)</sub> | 2.99 ms <sub>(2.88–3.65)</sub> | **2.1×** |
| orchestration.subscribeShell p95 | 1.51 ms <sub>(1.46–1.60)</sub> | 5.42 ms <sub>(4.84–5.75)</sub> | **3.6×** |
| orchestration.subscribeThread p50 | 4.62 ms <sub>(4.62–4.77)</sub> | 9.07 ms <sub>(8.63–9.25)</sub> | **2.0×** |
| orchestration.subscribeThread p95 | 5.17 ms <sub>(5.03–5.43)</sub> | 11.5 ms <sub>(10.9–11.6)</sub> | **2.2×** |
| orchestration.getThreadProjection p50 | 4.20 ms <sub>(4.19–4.22)</sub> | 8.15 ms <sub>(8.08–8.23)</sub> | **1.9×** |
| orchestration.getThreadProjection p95 | 4.39 ms <sub>(4.37–4.51)</sub> | 10.3 ms <sub>(9.80–10.3)</sub> | **2.3×** |
| orchestration.getTurnDiff p50 | 1.52 ms <sub>(1.50–1.56)</sub> | 18.3 ms <sub>(18.0–19.0)</sub> | **12.0×** |
| orchestration.getTurnDiff p95 | 1.68 ms <sub>(1.58–3.23)</sub> | 22.3 ms <sub>(21.4–23.6)</sub> | **13.3×** |

Installed size: Rust is one binary (102.7 MiB). The reference is Node (145.8 MiB), its bundle (15.9 MiB) and 39 external packages (447.1 MiB), 608.8 MiB in all; the table leaves out the 105.7 MiB of packages for features Rust lacks (local speech-to-text, Cursor turns).

Startup: 5 runs per server after one warm-up; idle measured over 10 s after 3 s. Latency: 3 servers each, 200 calls per RPC after 20 warm-up calls. Turns: 8 threads at once, 5 turns each, 3 runs.

## History

Ratios (Rust against the reference, higher is better for Rust) by commit, newest first.

| Date | Commit | Installed size | Start to first RPC | Memory at idle (RSS) | CPU while idle (per 10 s) | CPU while idle, large database with clients (per 10 s) | Memory at idle, large database | Peak memory, 3 clients opening long threads | GET / p99 while 3 clients open long threads | Peak memory, Codex turns | Peak memory, Claude turns | Codex turns per second | Claude turns per second | CPU per Codex turn | CPU per Claude turn |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2027-01-01 | `6b45026f` | 4.9× | 13.9× | 8.2× | 1.0× | 5.6× | 2.8× | 4.2× | 6.8× | 7.6× | 8.4× | 0.6× | 0.5× | 0.9× | 0.9× |
| 2026-12-30 | `d4211107` | 4.9× | 18.2× | 8.1× | 2.0× | 0.8× | 2.4× | 4.0× | 7.4× | 7.8× | 8.3× | 0.7× | 0.6× | 0.9× | 0.9× |
| 2026-12-30 | `bc91d2ce` | 4.9× | 20.8× | 8.2× | 2.0× | 1.1× | 3.0× | 4.4× | 5.6× | 7.7× | 8.3× | 0.8× | 0.7× | 1.0× | 1.0× |
| 2026-12-30 | `cb69bb66` | 2.1× | 25.6× | 9.7× | 1.0× | 1.0× | 2.8× | 5.4× | 22.5× | 8.4× | 8.7× | 0.9× | 0.8× | 1.0× | 0.9× |
| 2026-12-30 | `8c497212` | 2.2× | 22.0× | 9.7× | 2.0× | 1.0× | 2.7× | 5.4× | 24.8× | 8.4× | 8.7× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-29 | `b62196ed` | 2.1× | 25.6× | 9.7× | 1.0× | 0.7× | 2.7× | 5.5× | 3.3× | 8.4× | 8.7× | 0.9× | 0.8× | 1.1× | 0.9× |
| 2026-12-24 | `fc6b3d30` | 2.1× | 20.4× | 9.7× | 2.0× | 1.0× | 2.5× | 5.1× | 17.3× | 8.6× | 9.0× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-10 | `ffb4e913` | 2.4× | 28.6× | 11.2× | 3.0× | 2.3× | 2.8× | 3.7× | 17.0× | 10.2× | 10.6× | 0.7× | 0.7× | 1.0× | 1.0× |
